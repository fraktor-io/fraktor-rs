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

//! Replay one journal response at a time, observing state through the aggregate's callbacks.

use std::{
  slice,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::supervision::{ActorError, FailureCause},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_kernel::{
  journal::{JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
  snapshot::SnapshotStoreSettings,
};
use fraktor_persistence_typed_kernel::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffector, EventSourcedEffectorConfig, JournalFailureError, SnapshotAdapter,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::ManualTime;
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  aggregate_fixture::{lost_messages, run_until_idle, Event, IdAdapter, Lost, TestKit},
  failure_signals_spec::{backoff, observe_failures, Failures},
  four_phase_pekko_spec::{
    base_config, build_kit, simple_behavior, Cmd, CsvStateAdapter, MemJournal, MemSnapshotStore, OpReply,
  },
  mbt_support_test::{pick, replay_mbt, run_mbt, ReplayDriver},
};

const SPEC: &str = "specs/interface/persistence_typed_recovery_state_contract.qnt";

#[derive(Default)]
struct Trace {
  clones: AtomicUsize,
  panic_next: AtomicBool,
  fail_initial: AtomicBool,
  progress: AtomicUsize,
  commands: Mutex<Vec<Vec<u64>>>,
  signals: Mutex<Vec<(&'static str, usize)>>,
  recovered: Mutex<Option<Vec<u64>>>,
}

struct CountingState {
  values: Vec<u64>,
  trace: Arc<Trace>,
}

impl Clone for CountingState {
  fn clone(&self) -> Self {
    self.trace.clones.fetch_add(1, Ordering::SeqCst);
    Self { values: self.values.clone(), trace: self.trace.clone() }
  }
}

impl CountingState {
  fn new(values: Vec<u64>, trace: &Arc<Trace>) -> Self {
    trace.progress.store(values.len(), Ordering::SeqCst);
    Self { values, trace: trace.clone() }
  }

  fn apply(mut self, event: &Event) -> Self {
    assert!(!self.trace.panic_next.swap(false, Ordering::SeqCst), "replay panic");
    self.values.push(event.0);
    self.trace.progress.store(self.values.len(), Ordering::SeqCst);
    self
  }

  fn signal(&self, signal: &EffectorSignal) -> bool {
    let name = match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) => {
        assert!(cause.to_string().contains("replay panic"));
        "failed"
      },
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => "completed",
      | EffectorSignal::Actor(Signal::PostStop) => "stop",
      | EffectorSignal::Actor(Signal::PreRestart) => "restart",
      | EffectorSignal::Actor(Signal::Terminated(_)) => "note",
      | _ => return false,
    };
    self.trace.signals.lock().unwrap().push((name, self.values.len()));
    true
  }
}

struct CountingSnapshotAdapter(Arc<Trace>);
impl SnapshotAdapter<CountingState> for CountingSnapshotAdapter {
  fn adapt_from_journal(&self, from: &Message) -> Result<CountingState, ActorError> {
    Ok(CountingState::new(CsvStateAdapter.adapt_from_journal(from)?.0, &self.0))
  }

  fn adapt_to_journal(&self, _: &CountingState) -> Message {
    panic!("recovery does not save snapshots")
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Mode {
  StopDefault,
  BackoffRestart,
  OuterResume,
}

struct Running {
  kit: TestKit,
  journal: MemJournal,
  snaps: MemSnapshotStore,
  watched: ActorRef<()>,
  actor: ActorRef<usize>,
  trace: Arc<Trace>,
  lost: Lost,
  failures: Failures,
  queued: Arc<Mutex<Vec<String>>>,
  events: Vec<u64>,
  mode: Mode,
}

fn seed(kit: &TestKit, events: &[u64], snap: u64) {
  let config = base_config("entity").with_snapshot_when(move |_, _, seq| seq == snap);
  let actor = kit.spawn(simple_behavior(config, Default::default()));
  run_until_idle(kit);
  for &event in events {
    actor.tell(Cmd::Add(event));
    run_until_idle(kit);
  }
  kit.stop(&actor);
  run_until_idle(kit);
}

impl Running {
  fn start(mode: Mode, snap: u64, n: u64, handler: bool) -> Self {
    let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
    let settings =
      JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off));
    let kit = build_kit("RecoveryState", &journal, &snaps, settings, SnapshotStoreSettings::new(), 1, true);
    let events: Vec<_> = (1..=n).collect();
    seed(&kit, &events, snap);
    let lost = lost_messages::<usize>(&kit);
    snaps.load_gate.set_hold(true);
    journal.event_gate.set_hold(true);
    let trace = Arc::new(Trace::default());
    let initial = trace.clone();
    let mut cfg = EventSourcedEffectorConfig::new(
      "entity",
      move || {
        assert!(!initial.fail_initial.load(Ordering::SeqCst), "fallback failed");
        CountingState::new(vec![], &initial)
      },
      CountingState::apply,
      IdAdapter,
    )
    .with_snapshot_adapter(CountingSnapshotAdapter(trace.clone()));
    if handler {
      cfg = cfg.with_signal_handler(|state, signal| Ok(state.signal(signal)));
    }
    if mode == Mode::BackoffRestart {
      cfg = cfg.with_on_persist_failure(backoff());
    }
    let inner = EventSourcedEffector::behavior(cfg, move |_, state: &CountingState, effector| {
      *state.trace.recovered.lock().unwrap() = Some(state.values.clone());
      Ok(Behaviors::try_receive(move |_: &mut dyn ActorContext<usize>, _| {
        effector.with_state(|s| s.trace.commands.lock().unwrap().push(s.values.clone()))?;
        Ok(Behaviors::same())
      }))
    });
    let watched = kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped()));
    let target = watched.clone();
    let behavior = Behaviors::setup(move |ctx: &mut dyn ActorContext<usize>| {
      ctx.watch(&target);
      inner.clone()
    });
    let behavior = if mode == Mode::OuterResume {
      Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume())
    } else {
      behavior
    };
    let (actor, failures) = observe_failures(&kit, behavior, FailureCause::clone);
    if mode == Mode::BackoffRestart {
      actor.tell(1);
    }
    let mut running =
      Self { kit, journal, snaps, watched, actor, trace, lost, failures, events, mode, queued: Default::default() };
    running.queue_waiter();
    running
  }

  // Only one recovery permit is available. A second real actor cannot load its snapshot
  // until the first actor releases the permit.
  fn queue_waiter(&mut self) {
    self.queued = Default::default();
    let _waiting = self.kit.spawn(simple_behavior(base_config("waiting"), self.queued.clone()));
    run_until_idle(&self.kit);
    assert_eq!(self.snaps.load_gate.pending(), 1);
  }

  fn advance(&mut self, action: &str) {
    self.trace.signals.lock().unwrap().clear();
    match action {
      | "LoadSnapshot" => self.snaps.load_gate.release(OpReply::Ok),
      | "ReplayGoodEvent" | "ReplayPanicEvent" | "CompleteRecovery" => {
        self.trace.panic_next.store(action == "ReplayPanicEvent", Ordering::SeqCst);
        self.journal.event_gate.release(OpReply::Ok);
      },
      | "MidRecoverySignal" => self.watched.tell(()),
      | "BackoffElapsed" => {
        self.snaps.load_gate.set_hold(true);
        ManualTime::from_system(self.kit.system()).time_passes(Duration::from_secs(2));
        run_until_idle(&self.kit);
        self.queue_waiter();
      },
      | "SendCommand" => self.actor.tell(2),
      | "SendPoisonPill" => self.actor.clone().unsafe_upcast::<PoisonPill>().tell(PoisonPill),
      | _ => panic!("unexpected action {action}"),
    }
    run_until_idle(&self.kit);
    if matches!(action, "ReplayPanicEvent" | "CompleteRecovery") {
      if self.snaps.load_gate.pending() > 0 {
        self.snaps.load_gate.release(OpReply::Ok);
        run_until_idle(&self.kit);
      }
      if action == "ReplayPanicEvent" && self.journal.event_gate.pending() > 0 {
        self.journal.event_gate.release(OpReply::Ok);
        run_until_idle(&self.kit);
      }
    }
    if action == "CompleteRecovery" {
      assert_eq!(self.trace.recovered.lock().unwrap().as_ref(), Some(&self.events));
      if self.mode == Mode::BackoffRestart {
        assert_eq!(self.trace.commands.lock().unwrap().as_slice(), slice::from_ref(&self.events));
      }
    }
  }

  fn stopped(&self) -> bool {
    self.kit.system().classic().is_actor_terminated(&self.actor.to_classic().unwrap())
  }

  fn observe(&self) -> Observed {
    assert_eq!(self.trace.clones.load(Ordering::SeqCst), 0);
    let log = self.trace.signals.lock().unwrap();
    let state_val = self.trace.progress.load(Ordering::SeqCst);
    let names: Vec<_> = log
      .iter()
      .map(|(name, seen)| {
        assert_eq!(*seen, state_val);
        *name
      })
      .collect();
    let signals = match names.as_slice() {
      | [] => Signals::Silent,
      | ["failed", "stop"] => Signals::FailedThenStopped,
      | ["failed", "restart"] => Signals::FailedThenRestarting,
      | ["failed"] => Signals::FailedOnly,
      | ["stop"] => Signals::PostStop,
      | ["completed"] => Signals::Completed,
      | ["note"] => Signals::Note,
      | _ => panic!("unexpected signals {log:?}"),
    };
    let permit_held = self.queued.lock().unwrap().is_empty();
    let phase = if self.stopped() {
      Phase::Stopped
    } else if self.trace.recovered.lock().unwrap().is_some() {
      Phase::Ready
    } else if signals == Signals::FailedThenRestarting {
      Phase::BackingOff
    } else if !permit_held {
      Phase::ResumedFailed
    } else if self.snaps.load_gate.pending() > 0 {
      Phase::LoadingSnapshot
    } else {
      Phase::Replaying
    };
    let dead_letters = self.lost.lock().unwrap().iter().filter(|s| **s == "dead letter").count();
    Observed { signals, phase, state_val, permit_held, dead_letters }
  }
}

#[test]
fn should_replay_events_without_cloning_state_on_happy_path() {
  for (snap, handler) in [(0, false), (0, true), (2, true)] {
    let mut r = Running::start(Mode::StopDefault, snap, 5, handler);
    r.advance("LoadSnapshot");
    for i in snap + 1..=5 {
      r.advance("ReplayGoodEvent");
      if handler && i == 2 {
        r.advance("MidRecoverySignal");
        assert_eq!(r.observe().signals, Signals::Note);
      }
    }
    r.advance("CompleteRecovery");
    assert_eq!(r.observe().phase, Phase::Ready);
  }
}

#[test]
fn should_recover_cleanly_across_all_supervision_modes_when_apply_event_panics_mid_replay() {
  for mode in [Mode::StopDefault, Mode::BackoffRestart, Mode::OuterResume] {
    let mut r = Running::start(mode, 0, 2, true);
    for step in ["LoadSnapshot", "ReplayGoodEvent", "ReplayPanicEvent"] {
      r.advance(step);
    }
    let obs = r.observe();
    assert!(!obs.permit_held);
    assert_eq!(obs.state_val, 0);
    match mode {
      | Mode::StopDefault => assert_eq!(obs.signals, Signals::FailedThenStopped),
      | Mode::BackoffRestart => {
        assert_eq!(obs.signals, Signals::FailedThenRestarting);
        for step in ["BackoffElapsed", "LoadSnapshot", "ReplayGoodEvent", "ReplayGoodEvent", "CompleteRecovery"] {
          r.advance(step);
        }
      },
      | Mode::OuterResume => {
        assert_eq!(obs.signals, Signals::FailedOnly);
        r.advance("SendCommand");
        assert_eq!(r.observe().dead_letters, 1);
        r.advance("MidRecoverySignal");
        assert_eq!(r.observe().signals, Signals::Note);
        r.advance("SendPoisonPill");
        assert_eq!(r.observe().signals, Signals::PostStop);
      },
    }
  }
}

#[test]
fn a_panic_after_loading_a_snapshot_rebuilds_signal_state() {
  let mut r = Running::start(Mode::StopDefault, 1, 2, true);
  r.advance("LoadSnapshot");
  r.advance("MidRecoverySignal");
  assert_eq!(r.observe().state_val, 1);
  r.advance("ReplayPanicEvent");
  let obs = r.observe();
  assert_eq!(obs.state_val, 0);
  assert_eq!(obs.signals, Signals::FailedThenStopped);
  assert_eq!(obs.phase, Phase::Stopped);
  assert!(!obs.permit_held);
}

#[test]
fn double_fault_preserves_the_replay_cause_and_releases_the_permit() {
  let mut r = Running::start(Mode::StopDefault, 1, 2, true);
  r.advance("LoadSnapshot");
  r.trace.fail_initial.store(true, Ordering::SeqCst);
  r.advance("ReplayPanicEvent");
  assert!(r.stopped());
  assert!(r.trace.signals.lock().unwrap().is_empty());
  assert!(!r.queued.lock().unwrap().is_empty());
  let failures = r.failures.lock().unwrap();
  assert_eq!(failures.len(), 1);
  assert!(failures[0].is::<JournalFailureError>());
  assert!(failures[0].cause().and_then(FailureCause::message).unwrap().contains("replay panic"));
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Signals {
  Silent,
  Note,
  Completed,
  FailedThenStopped,
  FailedThenRestarting,
  FailedOnly,
  PostStop,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  LoadingSnapshot,
  Replaying,
  Ready,
  BackingOff,
  ResumedFailed,
  Stopped,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  signals: Signals,
  state_val: usize,
  permit_held: bool,
  dead_letters: usize,
}

#[derive(Clone, Copy, Default)]
enum Fault {
  #[default]
  None,
  ContinueAfterPanic,
  SkipSignals,
  KeepPermit,
  StaleAfterRestart,
  HandleDiscarded,
  StaleAfterSnapshot,
}

#[derive(Default)]
struct RecoveryDriver {
  running: Option<Running>,
  fault: Fault,
  action: String,
}

impl ItfReplayDriver for RecoveryDriver {
  type State = Observed;
  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.action = step.action_taken().into();
    if self.action == "Init" {
      self.running =
        Some(Running::start(pick(step, "mode"), pick(step, "snapshotSeq"), pick(step, "journalLen"), true));
    } else {
      self.running.as_mut().unwrap().advance(&self.action);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    let mut obs = self.running.as_ref().unwrap().observe();
    match self.fault {
      | Fault::ContinueAfterPanic => {
        if self.action == "ReplayPanicEvent" {
          obs.phase = Phase::Ready;
        }
      },
      | Fault::SkipSignals => {
        if self.action == "ReplayPanicEvent" {
          obs.signals = Signals::Silent;
        }
      },
      | Fault::KeepPermit => {
        if self.action == "ReplayPanicEvent" {
          obs.permit_held = true;
        }
      },
      | Fault::StaleAfterRestart => {
        if self.action == "CompleteRecovery" {
          obs.state_val = 0;
        }
      },
      | Fault::HandleDiscarded => {
        if self.action == "SendCommand" {
          obs.dead_letters = 0;
        }
      },
      | Fault::StaleAfterSnapshot => {
        if self.action == "ReplayGoodEvent" {
          obs.state_val -= 1;
        }
      },
      | Fault::None => {},
    }
    Ok(obs)
  }
}

impl Driver for RecoveryDriver {
  type State = Observed;
  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<RecoveryDriver> for Observed {
  fn from_driver(driver: &RecoveryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl ReplayDriver for RecoveryDriver {}

const STOP: &str = "panicOnSecondEventStopsWithSignalsTest";
const RESTART: &str = "panicWithBackoffRestartRecoversCleanlyTest";
const RESUME: &str = "panicUnderOuterResumeDiscardsAndStopsOnPoisonPillTest";
const SNAPSHOT: &str = "snapshotPlusEventsReplayTest";

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_matches_quint() {
  replay_mbt(
    SPEC,
    &[
      ("happyPathMultiEventReplayTest", 6),
      (SNAPSHOT, 5),
      ("midRecoverySignalThenReplayTest", 6),
      (STOP, 4),
      (RESTART, 9),
      (RESUME, 7),
    ],
    RecoveryDriver::default,
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recovery_rejects_mutants() {
  for (run, fault, divergence) in [
    (
      STOP,
      Fault::ContinueAfterPanic,
      r#"step 3 ReplayPanicEvent.phase: expected {"tag":"Stopped"}, got {"tag":"Ready"}"#,
    ),
    (
      STOP,
      Fault::SkipSignals,
      r#"step 3 ReplayPanicEvent.signals: expected {"tag":"FailedThenStopped"}, got {"tag":"Silent"}"#,
    ),
    (STOP, Fault::KeepPermit, "step 3 ReplayPanicEvent.permitHeld: expected false, got true"),
    (RESTART, Fault::StaleAfterRestart, "step 8 CompleteRecovery.stateVal: expected 2, got 0"),
    (RESUME, Fault::HandleDiscarded, "step 4 SendCommand.deadLetters: expected 1, got 0"),
    (SNAPSHOT, Fault::StaleAfterSnapshot, "step 2 ReplayGoodEvent.stateVal: expected 2, got 1"),
  ] {
    let driver = RecoveryDriver { fault, ..Default::default() };
    assert_eq!(run_mbt(SPEC, run, driver), Err(format!("{run} {divergence}")));
  }
}
