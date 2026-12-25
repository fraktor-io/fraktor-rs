// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `persistence_classic_eventsourced_contract.qnt` against a real
//! [`EventsourcedActor`] hosted in an [`ActorSystem`] wired to `/system/recoveryPermitter`
//! and [`AsyncWriteJournal`] (#2798).

use std::{
  collections::BTreeMap,
  future::{ready, Ready},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc as KernelArc,
};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};
use fraktor_persistence_kernel::{
  classic::{
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext,
    RecoveryEvent,
  },
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{DeleteMessagesFailure, DeleteMessagesSuccess},
    AsyncWriteJournal, JournalSettings,
  },
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_classic_eventsourced_contract.qnt";
const JOURNAL: &str = "mem-journal";
const DELETE_ALL_MODEL: i64 = 999;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Obs {
  last_seq_nr: i64,
  persisted: Vec<i64>,
  deferred: Vec<i64>,
  delete_ok: i64,
  delete_rejected: i64,
  unconfirmed: i64,
  user_unstashed: Vec<i64>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct ObservedState {
  obs: Obs,
}

#[derive(Clone, Default)]
struct HandClock(Arc<AtomicU64>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

#[derive(Clone, Default)]
struct InMemoryJournal(Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>);

impl JournalPort for InMemoryJournal {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let mut store = self.0.lock().expect("journal");
    let mut results = Vec::with_capacity(batches.len());
    for batch in batches {
      let entry = store.entry(batch.persistence_id().to_owned()).or_default();
      entry.extend(batch.records().iter().cloned());
      results.push(Ok(()));
    }
    ready(Ok(results))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let store = self.0.lock().expect("journal");
    if let Some(records) = store.get(persistence_id) {
      let mut emitted = 0_u64;
      for record in records {
        if record.sequence_nr >= from_sequence_nr && record.sequence_nr <= to_sequence_nr && !record.deleted {
          if emitted >= max {
            break;
          }
          if let Err(err) = callback(record.clone()) {
            return ready(Err(err));
          }
          emitted += 1;
        }
      }
    }
    ready(Ok(()))
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    let store = self.0.lock().expect("journal");
    let highest = store
      .get(persistence_id)
      .and_then(|rows| rows.iter().map(|r| r.sequence_nr).max())
      .unwrap_or(0)
      .max(from_sequence_nr);
    ready(Ok(highest))
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    let mut store = self.0.lock().expect("journal");
    if let Some(rows) = store.get_mut(persistence_id) {
      for row in rows.iter_mut() {
        if row.sequence_nr <= to_sequence_nr {
          row.deleted = true;
        }
      }
    }
    ready(Ok(()))
  }
}

struct SinkActor;

impl Actor for SinkActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Clone)]
enum TestCmd {
  Persist(i64),
  PersistAsync(i64),
  Defer(i64),
  DeferAsync(i64),
  Delete(u64),
  Deliver,
  Confirm(u64),
  UserStash(i64),
  UserUnstashAll,
}

struct ClassicMbtBehavior {
  obs: Arc<Mutex<Obs>>,
  sink_path: ActorPath,
  stashed_count: usize,
  unstash_remaining: usize,
}

impl PersistentActorBehavior for ClassicMbtBehavior {
  fn persistence_id(&self) -> &str {
    "classic-mbt-1"
  }

  fn at_least_once_delivery_config(&self) -> Option<AtLeastOnceDeliveryConfig> {
    Some(AtLeastOnceDeliveryConfig {
      redeliver_interval: Duration::from_secs(60),
      redelivery_burst_limit: 100,
      warn_after_number_of_unconfirmed_attempts: 5,
      max_unconfirmed_messages: 100,
    })
  }

  fn receive_recover(
    &mut self,
    _ctx: &mut RecoveryContext<'_, '_, Self>,
    _event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<TestCmd>() {
      match cmd.clone() {
        | TestCmd::Persist(evt) => {
          ctx.persist(Message::new(evt.to_string()), |this, cctx, msg| {
            let v: i64 = msg.downcast_ref::<String>().expect("str").parse().expect("i64");
            let mut obs = this.obs.lock().expect("obs");
            obs.last_seq_nr = cctx.last_sequence_nr() as i64;
            obs.persisted.push(v);
            Ok(())
          })?;
        },
        | TestCmd::PersistAsync(evt) => {
          ctx.persist_async(Message::new(evt.to_string()), |this, cctx, msg| {
            let v: i64 = msg.downcast_ref::<String>().expect("str").parse().expect("i64");
            let mut obs = this.obs.lock().expect("obs");
            obs.last_seq_nr = cctx.last_sequence_nr() as i64;
            obs.persisted.push(v);
            Ok(())
          })?;
        },
        | TestCmd::Defer(tag) => {
          ctx.defer(Message::new(tag), |this, _cctx, msg| {
            let v = *msg.downcast_ref::<i64>().expect("i64");
            this.obs.lock().expect("obs").deferred.push(v);
            Ok(())
          })?;
        },
        | TestCmd::DeferAsync(tag) => {
          ctx.defer_async(Message::new(tag), |this, _cctx, msg| {
            let v = *msg.downcast_ref::<i64>().expect("i64");
            this.obs.lock().expect("obs").deferred.push(v);
            Ok(())
          })?;
        },
        | TestCmd::Delete(to_seq) => {
          ctx.delete_messages(to_seq);
        },
        | TestCmd::Deliver => {
          let dest = self.sink_path.clone();
          ctx.deliver(dest, |id| Message::new(id)).expect("deliver");
          self.obs.lock().expect("obs").unconfirmed = ctx.number_of_unconfirmed() as i64;
        },
        | TestCmd::Confirm(id) => {
          ctx.confirm_delivery(id);
          self.obs.lock().expect("obs").unconfirmed = ctx.number_of_unconfirmed() as i64;
        },
        | TestCmd::UserStash(tag) => {
          if self.unstash_remaining > 0 {
            self.unstash_remaining -= 1;
            self.obs.lock().expect("obs").user_unstashed.push(tag);
          } else {
            self.stashed_count += 1;
            ctx.stash();
          }
        },
        | TestCmd::UserUnstashAll => {
          self.unstash_remaining += self.stashed_count;
          self.stashed_count = 0;
          ctx.unstash_all();
        },
      }
      return Ok(());
    }
    if message.is::<DeleteMessagesSuccess>() {
      self.obs.lock().expect("obs").delete_ok += 1;
    } else if message.is::<DeleteMessagesFailure>() {
      self.obs.lock().expect("obs").delete_rejected += 1;
    }
    Ok(())
  }
}

struct ClassicWorld {
  system: ActorSystem,
  actor: ActorRef,
  obs: Arc<Mutex<Obs>>,
}

impl ClassicWorld {
  fn new() -> Self {
    let journal = InMemoryJournal::default();
    let persistence_setup = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let j = journal.clone();
          Ok(AsyncWriteJournal::props(move || j.clone()))
        })
        .with_journal(JournalSettings::new()),
      )
      .with_default_journal(JOURNAL);
    let clock = HandClock::default();
    let setup =
      ActorSystemSetup::empty().with_setup(persistence_setup).with_setup(ClockSetup::new(KernelArc::new(clock)));
    let mut system = ActorSystem::with_setup("ClassicMbt", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let sink = system.actor_of(Props::new(|| SinkActor));
    let sink_path = sink.path().clone();
    let obs = Arc::new(Mutex::new(Obs::default()));
    let obs_clone = Arc::clone(&obs);
    let actor = system.actor_of(EventsourcedActor::props(move || ClassicMbtBehavior {
      obs: Arc::clone(&obs_clone),
      sink_path: sink_path.clone(),
      stashed_count: 0,
      unstash_remaining: 0,
    }));
    system.run_until_idle();
    Self { system, actor, obs }
  }

  fn send(&mut self, cmd: TestCmd) {
    self.actor.tell(cmd, self.actor.no_sender());
    self.system.run_until_idle();
  }

  fn observed(&self) -> ObservedState {
    ObservedState { obs: self.obs.lock().expect("obs").clone() }
  }
}

#[derive(Default)]
struct ClassicDriver {
  world: Option<ClassicWorld>,
}

impl ClassicDriver {
  fn world(&mut self) -> &mut ClassicWorld {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for ClassicDriver {
  type State = ObservedState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(ClassicWorld::new()),
      | "CmdPersist" => self.world().send(TestCmd::Persist(pick(step, "event"))),
      | "CmdPersistAsync" => self.world().send(TestCmd::PersistAsync(pick(step, "event"))),
      | "CmdDefer" => self.world().send(TestCmd::Defer(pick(step, "tag"))),
      | "CmdDeferAsync" => self.world().send(TestCmd::DeferAsync(pick(step, "tag"))),
      | "CmdDeleteMessages" => {
        let raw: i64 = pick(step, "toSeq");
        let to_seq = if raw == DELETE_ALL_MODEL { u64::MAX } else { raw as u64 };
        self.world().send(TestCmd::Delete(to_seq));
      },
      | "CmdDeliver" => self.world().send(TestCmd::Deliver),
      | "CmdConfirm" => {
        let id: i64 = pick(step, "id");
        self.world().send(TestCmd::Confirm(id as u64));
      },
      | "CmdUserStash" => self.world().send(TestCmd::UserStash(pick(step, "tag"))),
      | "CmdUserUnstashAll" => self.world().send(TestCmd::UserUnstashAll),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(ObservedState::default, ClassicWorld::observed))
  }
}

impl Driver for ClassicDriver {
  type State = ObservedState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ClassicDriver> for ObservedState {
  fn from_driver(driver: &ClassicDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_eventsourced_follows_the_model() {
  let runs = [("persistAndDeleteTest", 6), ("deliverAndConfirmTest", 5)];
  replay_mbt(SPEC, &runs, ClassicDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn classic_eventsourced_rejects_each_broken_model() {
  let mutants = [
    Mutant {
      name: "BugAllowsDeleteBeyondLastSeqNr",
      run: "persistAndDeleteTest",
      edits: &[("val allowed = (toSeq == DELETE_ALL) or (toSeq <= lastSeqNr)", "val allowed = true")],
      violates: ("invariant", "cmdDeleteMessages"),
      diverges: "persistAndDeleteTest step 2 CmdDeleteMessages.obs.deleteOk: expected 1, got 0",
    },
    Mutant {
      name: "BugRejectsDeleteAllSentinel",
      run: "persistAndDeleteTest",
      edits: &[("val allowed = (toSeq == DELETE_ALL) or (toSeq <= lastSeqNr)", "val allowed = toSeq <= lastSeqNr")],
      violates: ("invariant", "cmdDeleteMessages"),
      diverges: "persistAndDeleteTest step 4 CmdDeleteMessages.obs.deleteOk: expected 1, got 2",
    },
    Mutant {
      name: "BugConfirmDoesNotRemoveUnconfirmed",
      run: "deliverAndConfirmTest",
      edits: &[("val nextUnconfirmed = unconfirmedIds.exclude(Set(id))", "val nextUnconfirmed = unconfirmedIds")],
      violates: ("invariant", "cmdConfirm"),
      diverges: "deliverAndConfirmTest step 2 CmdConfirm.obs.unconfirmed: expected 1, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, ClassicDriver::default);
}
