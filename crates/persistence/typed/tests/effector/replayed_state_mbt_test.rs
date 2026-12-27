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

//! Replays `persistence_typed_replayed_state_contract.qnt` on a real aggregate whose journal hands over
//! one event per step (#3166).

use std::{
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behaviors, Signal},
};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_persistence_typed::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffector, EventSourcedEffectorConfig,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State as ReplayState, Step};
use serde::{Deserialize, Serialize};

use crate::{
  aggregate_fixture::{run_until_idle, test_kit_with_setup, Event, IdAdapter, State, TestKit},
  four_phase_pekko_spec::seed_events,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver},
};

const SPEC: &str = "specs/interface/persistence_typed_replayed_state_contract.qnt";
const JOURNAL: &str = "pekko.test.journal";
const ENTITY: &str = "replayed";

/// A replay that the journal has begun.
#[derive(Default)]
struct OpenReplay {
  callback: Option<RecoveryCallback>,
  end: Option<Result<(), JournalError>>,
  waker: Option<Waker>,
}

/// A journal that hands over an event, and ends a replay, when the test says so.
#[derive(Clone, Default)]
struct StepwiseJournal {
  rows: Arc<Mutex<Vec<JournalRecord>>>,
  replay: Arc<Mutex<OpenReplay>>,
}

impl StepwiseJournal {
  fn hand_over(&self, index: usize) {
    let record = self.rows.lock().expect("rows")[index].clone();
    let mut callback = self.replay.lock().expect("replay").callback.take().expect("an open replay");
    callback(record).expect("the journal actor takes the event");
    self.replay.lock().expect("replay").callback = Some(callback);
  }

  fn end_replay(&self, result: Result<(), JournalError>) {
    let waker = {
      let mut replay = self.replay.lock().expect("replay");
      replay.end = Some(result);
      replay.waker.take()
    };
    waker.expect("a waiting replay").wake();
  }
}

impl JournalPort for StepwiseJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let mut rows = self.rows.lock().expect("rows");
    let results = batches.into_iter().map(|batch| {
      rows.extend(batch.into_records());
      Ok(())
    });
    ready(Ok(results.collect()))
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    _: u64,
    _: u64,
    _: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.replay.lock().expect("replay").callback = Some(callback);
    let replay = Arc::clone(&self.replay);
    Box::pin(poll_fn(move |context| {
      let mut replay = replay.lock().expect("replay");
      replay.waker = Some(context.waker().clone());
      replay.end.take().map_or(Poll::Pending, Poll::Ready)
    }))
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(self.rows.lock().expect("rows").len() as u64))
  }
}

/// A variant of a sum type, by its name.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Variant {
  tag: String,
}

impl Variant {
  fn of(tag: &str) -> Self {
    Self { tag: tag.into() }
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct View {
  viewer: Variant,
  events: Vec<u64>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observed {
  phase: Variant,
  seen: Vec<View>,
}

struct Aggregate {
  kit: TestKit,
  actor: ActorRef<()>,
  journal: StepwiseJournal,
  breaks: Arc<AtomicBool>,
  seen: Arc<Mutex<Vec<View>>>,
  handed_over: usize,
}

impl Aggregate {
  fn start(has_handler: bool) -> Self {
    let journal = StepwiseJournal::default();
    let plugged = journal.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let journal = plugged.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    })
    // The filter would hold events back until it has seen the ones behind them.
    .with_journal(
      JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off)),
    );
    let persistence = PersistenceSetup::new().with_plugin(JOURNAL, plugin).with_default_journal(JOURNAL);
    let kit = test_kit_with_setup("ReplayedState", ActorSystemSetup::empty().with_setup(persistence));
    seed_events(&kit, ENTITY, &[1, 2, 3]);

    let (breaks, seen) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())));
    let broken = Arc::clone(&breaks);
    let mut config = EventSourcedEffectorConfig::new(
      ENTITY,
      || State(Vec::new(), PhantomData),
      move |mut state: State, event: &Event| {
        state.0.push(event.0);
        assert!(!broken.load(Ordering::SeqCst), "broken event");
        state
      },
      IdAdapter,
    );
    if has_handler {
      let signals = Arc::clone(&seen);
      config = config.with_signal_handler(move |state: &State, signal| {
        let viewer = match signal {
          | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => "OnRecoveryCompleted",
          | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => "OnRecoveryFailed",
          | EffectorSignal::Actor(Signal::PostStop) => "OnPostStop",
          | _ => return Ok(false),
        };
        signals.lock().expect("seen").push(View { viewer: Variant::of(viewer), events: state.0.clone() });
        Ok(true)
      });
    }
    let recovered = Arc::clone(&seen);
    let actor = kit.spawn(EventSourcedEffector::behavior(config, move |_, state: &State, _| {
      recovered.lock().expect("seen").push(View { viewer: Variant::of("OnRecovered"), events: state.0.clone() });
      Ok(Behaviors::receive_message(|()| Behaviors::same()))
    }));
    run_until_idle(&kit);
    Self { kit, actor, journal, breaks, seen, handed_over: 0 }
  }

  fn hand_over(&mut self) {
    self.journal.hand_over(self.handed_over);
    self.handed_over += 1;
  }

  fn observe(&self) -> Observed {
    let seen = self.seen.lock().expect("seen").clone();
    let actor = self.actor.to_classic().expect("a classic reference");
    let phase = if self.kit.system().classic().is_actor_terminated(&actor) {
      "Stopped"
    } else if seen.iter().any(|view| view.viewer.tag == "OnRecovered") {
      "Running"
    } else {
      "Replaying"
    };
    Observed { phase: Variant::of(phase), seen }
  }
}

#[derive(Default)]
struct ReplayedStateDriver(Option<Aggregate>);

impl ItfReplayDriver for ReplayedStateDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Aggregate::start(pick(step, "hasHandler")));
      return Ok(());
    }
    let aggregate = self.0.as_mut().expect("started");
    match step.action_taken() {
      | "ReplayEvent" => aggregate.hand_over(),
      | "ReplayBrokenEvent" => {
        aggregate.breaks.store(true, Ordering::SeqCst);
        aggregate.hand_over();
      },
      | "FailReplay" => aggregate.journal.end_replay(Err(JournalError::IoFailure("replay failed".into()))),
      | "CompleteReplay" => aggregate.journal.end_replay(Ok(())),
      | other => panic!("unknown action {other}"),
    }
    run_until_idle(&aggregate.kit);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.0.as_ref().expect("started").observe())
  }
}

impl Driver for ReplayedStateDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for ReplayedStateDriver {}

impl ReplayState<ReplayedStateDriver> for Observed {
  fn from_driver(driver: &ReplayedStateDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_recovering_aggregate_shows_the_applied_events() {
  let runs = [
    ("completeWithHandlerTest", 5),
    ("completeWithoutHandlerTest", 5),
    ("brokenEventWithHandlerTest", 4),
    ("brokenEventWithoutHandlerTest", 3),
    ("failedReplayWithHandlerTest", 3),
  ];
  replay_mbt(SPEC, &runs, ReplayedStateDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_recovering_aggregate_rejects_broken_views() {
  let mutants = [
    Mutant {
      name: "BugFailureForgetsTheState",
      run: "brokenEventWithHandlerTest",
      edits: &[("s.show(OnRecoveryFailed, s.applied)", "s.show(OnRecoveryFailed, [])")],
      violates: ("everyViewHasTheAppliedEvents", "replayBrokenEvent"),
      diverges: "brokenEventWithHandlerTest step 3 ReplayBrokenEvent.seen: expected [{\"events\":[],\"viewer\":{\"tag\":\"OnRecoveryFailed\"}},{\"events\":[1,2],\"viewer\":{\"tag\":\"OnPostStop\"}}], got [{\"events\":[1,2],\"viewer\":{\"tag\":\"OnRecoveryFailed\"}},{\"events\":[1,2],\"viewer\":{\"tag\":\"OnPostStop\"}}]",
    },
    Mutant {
      name: "BugFailureShowsTheBrokenEvent",
      run: "brokenEventWithHandlerTest",
      edits: &[(
        "s.show(OnRecoveryFailed, s.applied)",
        "s.show(OnRecoveryFailed, s.applied.append(s.applied.length() + 1))",
      )],
      violates: ("everyViewHasTheAppliedEvents", "replayBrokenEvent"),
      diverges: "brokenEventWithHandlerTest step 3 ReplayBrokenEvent.seen: expected [{\"events\":[1,2,3],\"viewer\":{\"tag\":\"OnRecoveryFailed\"}},{\"events\":[1,2],\"viewer\":{\"tag\":\"OnPostStop\"}}], got [{\"events\":[1,2],\"viewer\":{\"tag\":\"OnRecoveryFailed\"}},{\"events\":[1,2],\"viewer\":{\"tag\":\"OnPostStop\"}}]",
    },
    Mutant {
      name: "BugBrokenEventIsSkipped",
      run: "brokenEventWithoutHandlerTest",
      edits: &[(
        "state' = failed(state),\n    lastAction' = ReplayBrokenEvent",
        "state' = state,\n    lastAction' = ReplayBrokenEvent",
      )],
      violates: ("aBrokenEventStopsTheAggregate", "replayBrokenEvent"),
      diverges: "brokenEventWithoutHandlerTest step 2 ReplayBrokenEvent.phase: expected {\"tag\":\"Replaying\"}, got {\"tag\":\"Stopped\"}",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, ReplayedStateDriver::default);
}
