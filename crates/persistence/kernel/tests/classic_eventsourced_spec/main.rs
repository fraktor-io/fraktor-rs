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

//! Ported Apache Pekko v2.0.0 Classic `PersistentActor` (`Eventsourced` / `AtLeastOnceDelivery`)
//! integration specs exercising real `ActorSystem` hosting (#2798).

use std::{
  collections::BTreeMap,
  future::{ready, Ready},
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    error::IllegalStateError,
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
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, InternalStashOverflowStrategy,
    PersistentActorBehavior, RecoveryContext, RecoveryEvent,
  },
  delivery::{DeliverySnapshot, UnconfirmedDelivery},
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{DeleteMessagesFailure, DeleteMessagesSuccess},
    AsyncWriteJournal, JournalSettings,
  },
  snapshot::{SnapshotStore, SnapshotStoreSettings},
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};

mod context_operations_test;
mod default_reports_test;
mod delivery_defaults_test;
mod panicking_callbacks_test;
mod persist_all_test;
mod recovery_bounds_test;
mod rejection_hook_test;
mod stash_overflow_default_test;
mod typed_failures_test;

const JOURNAL: &str = "spec-journal";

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
struct MemJournal(Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>);

impl JournalPort for MemJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let mut store = self.0.lock().expect("journal");
    let mut results = Vec::with_capacity(batches.len());
    for batch in batches {
      store.entry(batch.persistence_id().to_owned()).or_default().extend(batch.records().iter().cloned());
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

fn build_system<J: JournalPort + Clone>(journal: J) -> ActorSystem {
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
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  ActorSystem::with_setup("ClassicSpec", Arc::new(ManualBoundary(ChannelBoundary::new())), setup)
}

struct Recorder(Arc<Mutex<Vec<String>>>);

impl Actor for Recorder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(s) = message.downcast_ref::<String>() {
      self.0.lock().expect("log").push(s.clone());
    } else if let Some(dl) = message.downcast_ref::<DeadLetter>() {
      if let Some(s) = dl.message().downcast_ref::<String>() {
        self.0.lock().expect("log").push(format!("dl:{s}"));
      }
    }
    Ok(())
  }
}

#[derive(Clone)]
enum SpecMsg {
  Persist(String),
  PersistAsync(String),
  Defer(String),
  DeferAsync(String),
  Delete(u64),
  Deliver(String),
  Confirm(u64),
}

struct SpecActor {
  pid: String,
  log: Arc<Mutex<Vec<String>>>,
  dest: Option<ActorPath>,
  overflow: InternalStashOverflowStrategy,
  internal_cap: Option<usize>,
}

impl PersistentActorBehavior for SpecActor {
  fn persistence_id(&self) -> &str {
    &self.pid
  }

  fn internal_stash_capacity(&self) -> Option<usize> {
    self.internal_cap
  }

  fn internal_stash_overflow_strategy(&self) -> Option<InternalStashOverflowStrategy> {
    Some(self.overflow.clone())
  }

  fn at_least_once_delivery_config(&self, _: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    self.dest.as_ref().map(|_| AtLeastOnceDeliveryConfig {
      redeliver_interval: Duration::from_secs(60),
      redelivery_burst_limit: 100,
      warn_after_number_of_unconfirmed_attempts: 5,
      max_unconfirmed_messages: 100,
    })
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) => {
        if let Some(s) = repr.payload.downcast_ref::<String>() {
          self.log.lock().expect("log").push(format!("rec:{s}"));
          if let Some(dest) = &self.dest {
            ctx.deliver(dest.clone(), |id| Message::new(format!("del:{id}:{s}"))).expect("deliver");
          }
        }
      },
      | RecoveryEvent::RecoveryCompleted => {
        self.log.lock().expect("log").push("rec:done".into());
      },
      | RecoveryEvent::SnapshotOffer(_) => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<SpecMsg>() {
      match cmd.clone() {
        | SpecMsg::Persist(ev) => {
          ctx.persist(Message::new(ev), |this, _c, m| {
            let s = m.downcast_ref::<String>().expect("str");
            this.log.lock().expect("log").push(format!("p:{s}"));
            Ok(())
          })?;
        },
        | SpecMsg::PersistAsync(ev) => {
          ctx.persist_async(Message::new(ev), |this, _c, m| {
            let s = m.downcast_ref::<String>().expect("str");
            this.log.lock().expect("log").push(format!("pa:{s}"));
            Ok(())
          })?;
        },
        | SpecMsg::Defer(ev) => {
          ctx.defer(self, Message::new(ev), |this, _c, m| {
            let s = m.downcast_ref::<String>().expect("str");
            this.log.lock().expect("log").push(format!("d:{s}"));
            Ok(())
          })?;
        },
        | SpecMsg::DeferAsync(ev) => {
          ctx.defer_async(self, Message::new(ev), |this, _c, m| {
            let s = m.downcast_ref::<String>().expect("str");
            this.log.lock().expect("log").push(format!("da:{s}"));
            Ok(())
          })?;
        },
        | SpecMsg::Delete(to_seq) => ctx.delete_messages(to_seq),
        | SpecMsg::Deliver(ev) => {
          let dest = self.dest.clone().expect("dest");
          ctx.persist(Message::new(ev), move |_this, c, m| {
            let s = m.downcast_ref::<String>().expect("str").clone();
            c.deliver(dest, move |id| Message::new(format!("del:{id}:{s}"))).expect("deliver");
            Ok(())
          })?;
        },
        | SpecMsg::Confirm(id) => {
          let ok = ctx.confirm_delivery(id);
          self.log.lock().expect("log").push(format!("confirm:{id}:{ok}"));
        },
      }
      return Ok(());
    }
    if let Some(s) = message.downcast_ref::<String>() {
      self.log.lock().expect("log").push(format!("cmd:{s}"));
    } else if let Some(ok) = message.downcast_ref::<DeleteMessagesSuccess>() {
      self.log.lock().expect("log").push(format!("del-ok:{}", ok.to_sequence_nr));
    } else if let Some(fail) = message.downcast_ref::<DeleteMessagesFailure>() {
      self.log.lock().expect("log").push(format!("del-fail:{}", fail.to_sequence_nr));
    }
    Ok(())
  }
}

#[test]
fn classic_persist_persist_async_defer_and_delete_validation() {
  let journal = MemJournal::default();
  let mut system = build_system(journal);
  let log = Arc::new(Mutex::new(Vec::new()));
  let log_c = Arc::clone(&log);
  let actor = system.actor_of(EventsourcedActor::props(move || SpecActor {
    pid: "p1".into(),
    log: Arc::clone(&log_c),
    dest: None,
    overflow: InternalStashOverflowStrategy::ThrowOverflowException,
    internal_cap: None,
  }));
  system.run_until_idle();

  actor.tell(SpecMsg::Persist("e1".into()), actor.no_sender());
  actor.tell(SpecMsg::PersistAsync("e2".into()), actor.no_sender());
  actor.tell(SpecMsg::Defer("d1".into()), actor.no_sender());
  actor.tell(SpecMsg::DeferAsync("da1".into()), actor.no_sender());
  actor.tell(SpecMsg::Delete(99), actor.no_sender());
  actor.tell(SpecMsg::Delete(1), actor.no_sender());
  actor.tell(SpecMsg::Delete(u64::MAX), actor.no_sender());
  system.run_until_idle();

  let entries = log.lock().expect("log").clone();
  assert!(entries.contains(&"rec:done".to_string()));
  assert!(entries.contains(&"p:e1".to_string()));
  assert!(entries.contains(&"pa:e2".to_string()));
  assert!(entries.contains(&"d:d1".to_string()));
  assert!(entries.contains(&"da:da1".to_string()));
  assert!(entries.contains(&"del-fail:99".to_string()));
  assert!(entries.contains(&"del-ok:1".to_string()));
  assert!(entries.contains(&format!("del-ok:{}", u64::MAX)));
}

#[test]
fn classic_at_least_once_delivery_recovers_and_delivers_after_replay() {
  let journal = MemJournal::default();
  let mut system = build_system(journal);
  let delivered = Arc::new(Mutex::new(Vec::new()));
  let delivered_c = Arc::clone(&delivered);
  let dest_actor = system.actor_of(Props::new(move || Recorder(Arc::clone(&delivered_c))));
  let dest_path = dest_actor.path();

  let log = Arc::new(Mutex::new(Vec::new()));
  let log_c = Arc::clone(&log);
  let dest_p = dest_path.clone();
  let actor = system.actor_of(EventsourcedActor::props(move || SpecActor {
    pid: "alod-1".into(),
    log: Arc::clone(&log_c),
    dest: Some(dest_p.clone()),
    overflow: InternalStashOverflowStrategy::ThrowOverflowException,
    internal_cap: None,
  }));
  system.run_until_idle();

  actor.tell(SpecMsg::Deliver("m1".into()), actor.no_sender());
  system.run_until_idle();
  assert_eq!(*delivered.lock().expect("delivered"), vec!["del:1:m1".to_string()]);

  actor.tell(SpecMsg::Confirm(1), actor.no_sender());
  actor.tell(SpecMsg::Confirm(1), actor.no_sender());
  system.run_until_idle();

  let entries = log.lock().expect("log").clone();
  assert!(entries.contains(&"confirm:1:true".to_string()));
  assert!(entries.contains(&"confirm:1:false".to_string()));

  // Re-host a second incarnation on the same journal: recovery replays "m1" and delivers after
  // replay.
  delivered.lock().expect("delivered").clear();
  let log2 = Arc::new(Mutex::new(Vec::new()));
  let log2_c = Arc::clone(&log2);
  let _actor2 = system.actor_of(EventsourcedActor::props(move || SpecActor {
    pid: "alod-1".into(),
    log: Arc::clone(&log2_c),
    dest: Some(dest_path.clone()),
    overflow: InternalStashOverflowStrategy::ThrowOverflowException,
    internal_cap: None,
  }));
  system.run_until_idle();
  assert_eq!(*delivered.lock().expect("delivered"), vec!["del:1:m1".to_string()]);
}

#[test]
fn classic_restart_resumes_recovery_stops_children_and_runs_post_stop() {
  struct RestartBehavior {
    log: Arc<Mutex<Vec<String>>>,
    child_stopped: Arc<AtomicBool>,
    post_stop_count: Arc<AtomicUsize>,
    children_started: Arc<AtomicUsize>,
  }

  struct ChildActor(Arc<AtomicBool>);
  impl Actor for ChildActor {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.0.store(true, Ordering::SeqCst);
      Ok(())
    }
  }

  impl PersistentActorBehavior for RestartBehavior {
    fn persistence_id(&self) -> &str {
      "restart-1"
    }

    fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let flag = Arc::clone(&self.child_stopped);
      ctx.actor_of(Props::new(move || ChildActor(Arc::clone(&flag))), "child").expect("child");
      self.children_started.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }

    fn receive_recover(
      &mut self,
      _ctx: &mut RecoveryContext<'_, '_, Self>,
      event: RecoveryEvent,
    ) -> Result<(), ActorError> {
      match event {
        | RecoveryEvent::Event(repr) => {
          if let Some(s) = repr.payload.downcast_ref::<String>() {
            self.log.lock().expect("log").push(format!("rec:{s}"));
          }
        },
        | RecoveryEvent::RecoveryCompleted => self.log.lock().expect("log").push("rec:done".into()),
        | RecoveryEvent::SnapshotOffer(_) => {},
      }
      Ok(())
    }

    fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
      if let Some(s) = message.downcast_ref::<String>() {
        if s == "boom" {
          return Err(IllegalStateError::new("boom".into()).into());
        }
        ctx.persist(Message::new(s.clone()), |this, _c, m| {
          let v = m.downcast_ref::<String>().expect("str");
          this.log.lock().expect("log").push(format!("p:{v}"));
          Ok(())
        })?;
      }
      Ok(())
    }

    fn post_stop(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.post_stop_count.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  let journal = MemJournal::default();
  let mut system = build_system(journal);
  let log = Arc::new(Mutex::new(Vec::new()));
  let child_stopped = Arc::new(AtomicBool::new(false));
  let post_stop_count = Arc::new(AtomicUsize::new(0));
  let children_started = Arc::new(AtomicUsize::new(0));
  let started_c = Arc::clone(&children_started);
  let (log_c, cs_c, ps_c) = (Arc::clone(&log), Arc::clone(&child_stopped), Arc::clone(&post_stop_count));
  let actor = system.actor_of(EventsourcedActor::props(move || RestartBehavior {
    log: Arc::clone(&log_c),
    child_stopped: Arc::clone(&cs_c),
    post_stop_count: Arc::clone(&ps_c),
    children_started: Arc::clone(&started_c),
  }));
  system.run_until_idle();

  actor.tell("e1".to_string(), actor.no_sender());
  system.run_until_idle();
  actor.tell("boom".to_string(), actor.no_sender());
  system.run_until_idle();
  actor.tell("e2".to_string(), actor.no_sender());
  system.run_until_idle();

  assert!(child_stopped.load(Ordering::SeqCst));
  assert_eq!(children_started.load(Ordering::SeqCst), 2, "the restarted instance runs pre_start again");
  assert!(post_stop_count.load(Ordering::SeqCst) >= 1);
  let entries = log.lock().expect("log").clone();
  assert!(entries.contains(&"rec:e1".to_string()), "entries={entries:?}");
  assert!(entries.contains(&"p:e2".to_string()), "entries={entries:?}");
}

#[test]
fn classic_rejected_write_pops_pending_handler_and_unblocks_subsequent_writes() {
  #[derive(Clone, Default)]
  struct RejectFirstJournal {
    inner: MemJournal,
    rejected_once: Arc<Mutex<bool>>,
  }

  impl JournalPort for RejectFirstJournal {
    type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
    type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
    type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
    type WriteFuture<'a> = Ready<WriteResult>;

    fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
      let mut flag = self.rejected_once.lock().expect("flag");
      if !*flag {
        *flag = true;
        return ready(Ok(vec![Err(JournalError::Rejected("bad".into()))]));
      }
      self.inner.write_messages(batches)
    }

    fn replay_messages<'a>(
      &'a self,
      persistence_id: &'a str,
      from_sequence_nr: u64,
      to_sequence_nr: u64,
      max: u64,
      callback: RecoveryCallback,
    ) -> Self::ReplayFuture<'a> {
      self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, callback)
    }

    fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
      self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr)
    }

    fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
      self.inner.delete_messages_to(persistence_id, to_sequence_nr)
    }
  }

  struct RejectBehavior(Arc<Mutex<Vec<String>>>);
  impl PersistentActorBehavior for RejectBehavior {
    fn persistence_id(&self) -> &str {
      "rej-1"
    }

    fn receive_recover(
      &mut self,
      _ctx: &mut RecoveryContext<'_, '_, Self>,
      _event: RecoveryEvent,
    ) -> Result<(), ActorError> {
      Ok(())
    }

    fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
      if let Some(s) = message.downcast_ref::<String>() {
        let tag = s.clone();
        ctx.persist(Message::new(s.clone()), move |this, _c, m| {
          let payload = m.downcast_ref::<String>().expect("str");
          this.0.lock().expect("log").push(format!("ok:{tag}:{payload}"));
          Ok(())
        })?;
      }
      Ok(())
    }

    fn on_persist_rejected(
      &mut self,
      _: &mut CommandContext<'_, '_, Self>,
      _cause: &ActorError,
      event: &Message,
      seq_nr: u64,
    ) {
      let s = event.downcast_ref::<String>().expect("str");
      self.0.lock().expect("log").push(format!("rej:{seq_nr}:{s}"));
    }
  }

  let journal = RejectFirstJournal::default();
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
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let mut system = ActorSystem::with_setup("RejectSpec", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  let log = Arc::new(Mutex::new(Vec::new()));
  let log_c = Arc::clone(&log);
  let actor = system.actor_of(EventsourcedActor::props(move || RejectBehavior(Arc::clone(&log_c))));
  system.run_until_idle();

  actor.tell("first".to_string(), actor.no_sender());
  actor.tell("second".to_string(), actor.no_sender());
  system.run_until_idle();

  let entries = log.lock().expect("log").clone();
  assert_eq!(entries, vec!["rej:1:first".to_string(), "ok:second:second".to_string()]);
}

#[test]
/// `AtLeastOnceDelivery.scala:371-377` replaces the state only: it neither sends nor starts the
/// timer.
fn classic_set_delivery_snapshot_after_recovery_only_replaces_the_state() {
  struct RestoreBehavior {
    dest: ActorPath,
    unconfirmed: Arc<Mutex<u64>>,
  }

  impl PersistentActorBehavior for RestoreBehavior {
    fn persistence_id(&self) -> &str {
      "restore-alod-1"
    }

    fn at_least_once_delivery_config(&self, _: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
      Some(AtLeastOnceDeliveryConfig {
        redeliver_interval: Duration::from_secs(60),
        redelivery_burst_limit: 10,
        warn_after_number_of_unconfirmed_attempts: 5,
        max_unconfirmed_messages: 10,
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
      if message.downcast_ref::<String>().is_some_and(|s| s == "restore") {
        let snap = DeliverySnapshot {
          current_delivery_id: 7,
          unconfirmed_deliveries: vec![UnconfirmedDelivery {
            delivery_id: 7,
            destination: self.dest.clone(),
            message: Message::new("restored-7".to_string()),
          }],
        };
        ctx.set_delivery_snapshot(snap);
        *self.unconfirmed.lock().expect("unconfirmed") = ctx.number_of_unconfirmed();
      }
      Ok(())
    }
  }

  let journal = MemJournal::default();
  let mut system = build_system(journal);
  let delivered = Arc::new(Mutex::new(Vec::new()));
  let delivered_c = Arc::clone(&delivered);
  let unconfirmed = Arc::new(Mutex::new(0));
  let unconfirmed_c = Arc::clone(&unconfirmed);
  let dest = system.actor_of(Props::new(move || Recorder(Arc::clone(&delivered_c))));
  let dest_path = dest.path();
  let actor = system.actor_of(EventsourcedActor::props(move || RestoreBehavior {
    dest: dest_path.clone(),
    unconfirmed: Arc::clone(&unconfirmed_c),
  }));
  system.run_until_idle();

  actor.tell("restore".to_string(), actor.no_sender());
  system.run_until_idle();
  assert_eq!(*unconfirmed.lock().expect("unconfirmed"), 1);
  assert_eq!(*delivered.lock().expect("delivered"), Vec::<String>::new());
}

/// `Eventsourced.scala:795-803`: the default supervision stops the actor instead of restarting it.
#[test]
fn classic_failure_on_recovery_completed_stops_the_actor() {
  struct FailingRecovery {
    recoveries: Arc<AtomicUsize>,
    stops: Arc<AtomicUsize>,
  }

  impl PersistentActorBehavior for FailingRecovery {
    fn persistence_id(&self) -> &str {
      "failing-recovery-1"
    }

    fn receive_recover(
      &mut self,
      _ctx: &mut RecoveryContext<'_, '_, Self>,
      _event: RecoveryEvent,
    ) -> Result<(), ActorError> {
      self.recoveries.fetch_add(1, Ordering::SeqCst);
      if self.recoveries.load(Ordering::SeqCst) < 10 {
        return Err(IllegalStateError::new("boom".into()).into());
      }
      Ok(())
    }

    fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn post_stop(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.stops.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  let mut system = build_system(MemJournal::default());
  let (recoveries, stops) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (recoveries_c, stops_c) = (Arc::clone(&recoveries), Arc::clone(&stops));
  system.actor_of(EventsourcedActor::props(move || FailingRecovery {
    recoveries: Arc::clone(&recoveries_c),
    stops: Arc::clone(&stops_c),
  }));
  system.run_until_idle();

  assert_eq!(recoveries.load(Ordering::SeqCst), 1);
  assert_eq!(stops.load(Ordering::SeqCst), 1);
}

/// `Eventsourced.scala:92`: every incarnation writes with an UUID of its own.
#[test]
fn classic_writer_uuid_is_a_new_random_uuid_for_each_incarnation() {
  let journal = MemJournal::default();
  let mut system = build_system(journal.clone());
  for pid in ["uuid-1", "uuid-2"] {
    let actor = system.actor_of(EventsourcedActor::props(move || SpecActor {
      pid: pid.into(),
      log: Arc::default(),
      dest: None,
      overflow: InternalStashOverflowStrategy::ThrowOverflowException,
      internal_cap: None,
    }));
    actor.tell(SpecMsg::Persist("e".into()), actor.no_sender());
  }
  system.run_until_idle();

  let store = journal.0.lock().expect("journal");
  let uuids: Vec<String> = store.values().flatten().map(|record| record.writer_uuid.to_string()).collect();
  assert_eq!(uuids.len(), 2);
  assert_ne!(uuids[0], uuids[1]);
  for uuid in uuids {
    let groups: Vec<&str> = uuid.split('-').collect();
    assert_eq!(groups.iter().map(|group| group.len()).collect::<Vec<_>>(), [8, 4, 4, 4, 12], "{uuid}");
    assert!(groups[2].starts_with('4') && groups[3].starts_with(['8', '9', 'a', 'b']), "{uuid}");
  }
}

#[derive(Clone)]
struct FailingSnapshotStore {
  fail_load: bool,
}

impl SnapshotStorePort for FailingSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _persistence_id: &'a str, _criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    if self.fail_load {
      ready(Err(SnapshotError::Unavailable("corrupt snapshot".into())))
    } else {
      ready(Ok(None))
    }
  }

  fn save_snapshot(&self, _snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(
    &'a self,
    _persistence_id: &'a str,
    _sequence_nr: u64,
    _timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(
    &'a self,
    _persistence_id: &'a str,
    _criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

struct SnapshotRecoveryProbe {
  pid: String,
  snapshot_plugin: String,
  log: Arc<Mutex<Vec<String>>>,
  failures: Arc<Mutex<Vec<(String, bool)>>>,
  stops: Arc<AtomicUsize>,
}

impl PersistentActorBehavior for SnapshotRecoveryProbe {
  fn persistence_id(&self) -> &str {
    &self.pid
  }

  fn snapshot_plugin_id(&self) -> &str {
    &self.snapshot_plugin
  }

  fn receive_recover(
    &mut self,
    _ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::SnapshotOffer(_) => self.log.lock().expect("log").push("snapshot".into()),
      | RecoveryEvent::Event(repr) => {
        let text = repr.payload.downcast_ref::<String>().expect("string event");
        self.log.lock().expect("log").push(format!("rec:{text}"));
      },
      | RecoveryEvent::RecoveryCompleted => self.log.lock().expect("log").push("recovered".into()),
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>().cloned() {
      ctx.persist(Message::new(text), |this, _ctx, event| {
        let text = event.downcast_ref::<String>().expect("string event");
        this.log.lock().expect("log").push(format!("cmd:{text}"));
        Ok(())
      })?;
    }
    Ok(())
  }

  fn on_recovery_failure(
    &mut self,
    _: &mut RecoveryContext<'_, '_, Self>,
    cause: &ActorError,
    event: Option<&Message>,
  ) {
    self.failures.lock().expect("failures").push((cause.to_string(), event.is_some()));
  }

  fn post_stop(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.stops.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// `Eventsourced.scala:696-715`: `SnapshotStoreSettings::with_snapshot_is_optional(true)`
/// propagates from the resolved snapshot store plugin into live `EventsourcedActor` recovery,
/// falling back to replaying all journal events on `LoadSnapshotFailed`.
#[test]
fn classic_snapshot_is_optional_true_falls_back_to_event_replay_on_load_failure() {
  let journal = MemJournal::default();
  {
    let mut seed_system = build_system(journal.clone());
    let seed = seed_system.actor_of(EventsourcedActor::props(|| SpecActor {
      pid: "snap-opt-true".into(),
      log: Arc::default(),
      dest: None,
      overflow: InternalStashOverflowStrategy::ThrowOverflowException,
      internal_cap: None,
    }));
    seed.tell(SpecMsg::Persist("e1".into()), seed.no_sender());
    seed.tell(SpecMsg::Persist("e2".into()), seed.no_sender());
    seed_system.run_until_idle();
  }

  let default_snap = "failing-optional-snap";
  let named_snap = "named-optional-snap";
  let persistence_setup = PersistenceSetup::new()
    .with_plugin(
      JOURNAL,
      PluginSettings::new(move |_, _| {
        let j = journal.clone();
        Ok(AsyncWriteJournal::props(move || j.clone()))
      })
      .with_journal(JournalSettings::new()),
    )
    .with_default_journal(JOURNAL)
    .with_plugin(
      default_snap,
      PluginSettings::new(|_, _| Ok(SnapshotStore::props(|| FailingSnapshotStore { fail_load: true })))
        .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(true)),
    )
    .with_default_snapshot_store(default_snap)
    .with_plugin(
      named_snap,
      PluginSettings::new(|_, _| Ok(SnapshotStore::props(|| FailingSnapshotStore { fail_load: true })))
        .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(true)),
    );
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let mut system = ActorSystem::with_setup("SnapOptTrue", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);

  let (log, failures, stops) = (Arc::default(), Arc::default(), Arc::new(AtomicUsize::new(0)));
  let (log_c, failures_c, stops_c) = (Arc::clone(&log), Arc::clone(&failures), Arc::clone(&stops));
  let actor = system.actor_of(EventsourcedActor::props(move || SnapshotRecoveryProbe {
    pid: "snap-opt-true".into(),
    snapshot_plugin: String::new(),
    log: Arc::clone(&log_c),
    failures: Arc::clone(&failures_c),
    stops: Arc::clone(&stops_c),
  }));
  actor.tell("e3".to_string(), actor.no_sender());
  system.run_until_idle();

  assert_eq!(*log.lock().expect("log"), vec!["rec:e1", "rec:e2", "recovered", "cmd:e3"]);
  assert!(failures.lock().expect("failures").is_empty());
  assert_eq!(stops.load(Ordering::SeqCst), 0);

  // Also verify explicit `snapshot_plugin_id()` resolves the named plugin's `snapshot_is_optional`.
  let (named_log, named_failures, named_stops) = (Arc::default(), Arc::default(), Arc::new(AtomicUsize::new(0)));
  let (nl, nf, ns) = (Arc::clone(&named_log), Arc::clone(&named_failures), Arc::clone(&named_stops));
  system.actor_of(EventsourcedActor::props(move || SnapshotRecoveryProbe {
    pid: "snap-opt-true".into(),
    snapshot_plugin: named_snap.into(),
    log: Arc::clone(&nl),
    failures: Arc::clone(&nf),
    stops: Arc::clone(&ns),
  }));
  system.run_until_idle();

  assert_eq!(*named_log.lock().expect("log"), vec!["rec:e1", "rec:e2", "rec:e3", "recovered"]);
  assert!(named_failures.lock().expect("failures").is_empty());
  assert_eq!(named_stops.load(Ordering::SeqCst), 0);
}

/// `Eventsourced.scala:696-721`: with `snapshot-is-optional = false` (default),
/// `LoadSnapshotFailed` invokes `on_recovery_failure(cause, None)`, stops the actor, and returns
/// its recovery permit.
#[test]
fn classic_snapshot_is_optional_false_fails_recovery_and_stops_actor_on_load_failure() {
  let journal = MemJournal::default();
  {
    let mut seed_system = build_system(journal.clone());
    let seed = seed_system.actor_of(EventsourcedActor::props(|| SpecActor {
      pid: "snap-opt-false".into(),
      log: Arc::default(),
      dest: None,
      overflow: InternalStashOverflowStrategy::ThrowOverflowException,
      internal_cap: None,
    }));
    seed.tell(SpecMsg::Persist("e1".into()), seed.no_sender());
    seed_system.run_until_idle();
  }

  let strict_snap = "failing-strict-snap";
  let healthy_snap = "healthy-snap";
  let persistence_setup = PersistenceSetup::new()
    .with_max_concurrent_recoveries(1)
    .with_plugin(
      JOURNAL,
      PluginSettings::new(move |_, _| {
        let j = journal.clone();
        Ok(AsyncWriteJournal::props(move || j.clone()))
      })
      .with_journal(JournalSettings::new()),
    )
    .with_default_journal(JOURNAL)
    .with_plugin(
      strict_snap,
      PluginSettings::new(|_, _| Ok(SnapshotStore::props(|| FailingSnapshotStore { fail_load: true })))
        .with_snapshot_store(SnapshotStoreSettings::new()),
    )
    .with_default_snapshot_store(strict_snap)
    .with_plugin(
      healthy_snap,
      PluginSettings::new(|_, _| Ok(SnapshotStore::props(|| FailingSnapshotStore { fail_load: false })))
        .with_snapshot_store(SnapshotStoreSettings::new()),
    );
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence_setup)
    .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let mut system = ActorSystem::with_setup("SnapOptFalse", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);

  let (log, failures, stops) = (Arc::default(), Arc::default(), Arc::new(AtomicUsize::new(0)));
  let (log_c, failures_c, stops_c) = (Arc::clone(&log), Arc::clone(&failures), Arc::clone(&stops));
  system.actor_of(EventsourcedActor::props(move || SnapshotRecoveryProbe {
    pid: "snap-opt-false".into(),
    snapshot_plugin: String::new(),
    log: Arc::clone(&log_c),
    failures: Arc::clone(&failures_c),
    stops: Arc::clone(&stops_c),
  }));
  system.run_until_idle();

  assert!(log.lock().expect("log").is_empty());
  let recorded = failures.lock().expect("failures").clone();
  assert_eq!(recorded.len(), 1);
  assert!(recorded[0].0.contains("corrupt snapshot"), "{}", recorded[0].0);
  assert!(!recorded[0].1, "LoadSnapshotFailed passes event = None");
  assert_eq!(stops.load(Ordering::SeqCst), 1);

  // Recovery permit (capacity 1) must have been returned so a subsequent actor can recover.
  let (next_log, next_failures, next_stops) = (Arc::default(), Arc::default(), Arc::new(AtomicUsize::new(0)));
  let (nl, nf, ns) = (Arc::clone(&next_log), Arc::clone(&next_failures), Arc::clone(&next_stops));
  system.actor_of(EventsourcedActor::props(move || SnapshotRecoveryProbe {
    pid: "snap-opt-false".into(),
    snapshot_plugin: healthy_snap.into(),
    log: Arc::clone(&nl),
    failures: Arc::clone(&nf),
    stops: Arc::clone(&ns),
  }));
  system.run_until_idle();

  assert_eq!(*next_log.lock().expect("log"), vec!["rec:e1", "recovered"]);
  assert!(next_failures.lock().expect("failures").is_empty());
  assert_eq!(next_stops.load(Ordering::SeqCst), 0);
}
