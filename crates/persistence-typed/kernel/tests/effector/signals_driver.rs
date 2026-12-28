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

//! Replays signal traces with watched actors, a held journal and a parent observing child failures.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    logging::{Error as ErrorEvent, LogEvent},
    supervision::{ActorError, FailureCause},
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, DeathPactError, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_typed_kernel::{
  signal::{EffectorSignal, EventSourcedSignal},
  EffectorError, EventRejectedError, EventSourcedEffector, JournalFailureError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::ManualTime;
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize};

use crate::{
  aggregate_fixture::{
    aggregate, config, lost_commands, note, persistence_setup, run_until_idle, test_kit_with_setup, Answer, Command,
    Entry, Fixture, HeldJournal, Kind, Log, Lost, Reaction, Resumable, TestKit, Tools, Watched,
  },
  failure_signals_spec::{backoff, observe_failures, Failures},
  mbt_support_test::{pick, ReplayDriver},
};

#[derive(Deserialize)]
struct Constructor {
  tag: String,
}

fn tag<'de, D: Deserializer<'de>>(from: D) -> Result<String, D::Error> {
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

fn entries<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<Entry>, D::Error> {
  #[derive(Deserialize)]
  struct Record {
    what: Constructor,
    id: u64,
  }
  let rows = Vec::<Record>::deserialize(from)?;
  Ok(rows.into_iter().map(|row| Entry { what: row.what.tag.to_lowercase(), id: row.id }).collect())
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Observed {
  #[serde(deserialize_with = "tag")]
  phase: String,
  #[serde(deserialize_with = "tag")]
  failure: String,
  failure_signals_delivered: usize,
  handler_error_logged: bool,
  #[serde(deserialize_with = "entries")]
  log: Vec<Entry>,
  journal: Vec<u64>,
  unhandled: usize,
  dead_letters: usize,
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Mode {
  NoHandler,
  ObserveOnly,
  FailOnRecoverySignal,
  FailOnWriteSignal,
  ResumeBatch,
  RestartWrite,
}

fn failure_name(failure: &FailureCause, recovered: bool) -> &'static str {
  if failure.is::<EventRejectedError>() {
    "PersistRejected"
  } else if failure.is::<JournalFailureError>() {
    if recovered {
      "PersistFailed"
    } else {
      "RecoveryCause"
    }
  } else if failure.is::<Resumable>() {
    "HandlerReplaced"
  } else if failure.is::<DeathPactError>() {
    "DeathPact"
  } else if failure
    .with_ref::<EffectorError, _>(|err| matches!(err, EffectorError::ChangedBySignal))
    .expect("effector error")
    == Some(true)
  {
    "ChangedBySignal"
  } else {
    panic!("unexpected failure {failure:?}")
  }
}

fn listen(kit: &TestKit, log: Log) {
  let system = kit.system().classic();
  let listener =
    system.downgrade().function_ref("signal-errors", move |_: Option<&ClassicActorRef>, message: Message| {
      let Some(event) = message.downcast_ref::<ErrorEvent>() else { return };
      let text = event.message().unwrap_or_default();
      if text.starts_with("Error while processing signal") {
        note(&log, if text.contains("RecoveryFailed") { "recoveryhandlerlogged" } else { "recoverysignallogged" }, 0);
      }
    });
  system.event_stream().subscribe(Some(listener), EventClass::of::<ErrorEvent>());
}

fn on_signal(mode: Mode, log: &Log, watched: &Watched, signal: &EffectorSignal) -> Result<bool, ActorError> {
  let cause = match signal {
    | EffectorSignal::Actor(Signal::Terminated(ended)) => {
      let (_, reaction) = watched.iter().find(|(actor, _)| actor == ended.actor_ref()).expect("watched actor");
      return match reaction {
        | Reaction::Note => {
          note(log, "recoverysignal", 0);
          Ok(true)
        },
        | Reaction::Crash => Err(ActorError::custom(Resumable)),
        | _ => Ok(false),
      };
    },
    | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => {
      note(log, "recoveryfailedsignal", 0);
      return if mode == Mode::FailOnRecoverySignal { Err(ActorError::custom(Resumable)) } else { Ok(true) };
    },
    | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistFailed(cause)) => {
      note(log, "persistfailedsignal", 0);
      cause
    },
    | EffectorSignal::Persistence(EventSourcedSignal::JournalPersistRejected(cause)) => {
      note(log, "persistrejectedsignal", 0);
      cause
    },
    | _ => return Ok(false),
  };
  match mode {
    | Mode::FailOnWriteSignal => {
      note(log, "persisthandlerfailed", 0);
      Err(ActorError::custom(Resumable))
    },
    | Mode::RestartWrite => Err(JournalFailureError::persist("orders", 1, cause.clone()).into()),
    | _ => Ok(true),
  }
}

fn behavior(
  mode: Mode,
  fixture: &Fixture,
  recovered: Arc<AtomicBool>,
  restarting: Arc<AtomicBool>,
) -> Behavior<Command> {
  let mut cfg = config();
  if mode != Mode::NoHandler {
    let (log, watched) = (fixture.log.clone(), fixture.watched.clone());
    let pending = restarting.clone();
    cfg = cfg.with_signal_handler(move |_, signal| {
      if matches!(signal, EffectorSignal::Actor(Signal::PreRestart)) {
        pending.store(true, Ordering::Release);
      }
      on_signal(mode, &log, &watched, signal)
    });
  }
  if mode == Mode::RestartWrite {
    cfg = cfg.with_on_persist_failure(backoff());
  }
  let (log, watched) = (fixture.log.clone(), fixture.watched.clone());
  let inner = EventSourcedEffector::behavior(cfg, move |_, _, effector| {
    restarting.store(false, Ordering::Release);
    recovered.store(true, Ordering::Release);
    Ok(aggregate(Tools::new(effector, log.clone(), watched.clone())))
  });
  let watched = fixture.watched.clone();
  let actor = Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
    for (actor, _) in watched.iter() {
      ctx.watch(actor);
    }
    inner.clone()
  });
  if mode == Mode::ResumeBatch {
    Behaviors::supervise(actor).on_failure_any(SupervisorStrategy::resume())
  } else {
    actor
  }
}

fn notifications(log: &[Entry]) -> usize {
  log
    .iter()
    .filter(|e| matches!(e.what.as_str(), "recoveryfailedsignal" | "persistfailedsignal" | "persistrejectedsignal"))
    .count()
}

struct Running {
  fixture: Fixture,
  child: ActorRef<Command>,
  failures: Failures<(FailureCause, usize)>,
  resume_batch: bool,
  lost: Lost,
  recovered: Arc<AtomicBool>,
  restarting: Arc<AtomicBool>,
  sent: u64,
  signals: usize,
}

impl Running {
  fn start(mode: Mode) -> Self {
    let journal = HeldJournal::default();
    let kit = test_kit_with_setup("Signals", ManualTime::config().with_setup(persistence_setup(&journal)));
    let lost = lost_commands(&kit);
    let choices = [Reaction::Note, Reaction::Ignore, Reaction::Switch, Reaction::Stop, Reaction::Crash];
    let fixture = Fixture::over(kit, journal, &[choices, choices].concat());
    let recovered = Arc::new(AtomicBool::new(false));
    listen(&fixture.kit, fixture.log.clone());
    let restarting = Arc::new(AtomicBool::new(false));
    // Count only notifications that have already reached the handler when the parent sees ChildFailed.
    let log = fixture.log.clone();
    let actor = behavior(mode, &fixture, recovered.clone(), restarting.clone());
    let (child, failures) = observe_failures(&fixture.kit, actor, move |cause| {
      (cause.clone(), notifications(&log.entries.lock().expect("log")))
    });
    Self {
      fixture,
      child,
      failures,
      resume_batch: mode == Mode::ResumeBatch,
      lost,
      recovered,
      restarting,
      sent: 0,
      signals: 0,
    }
  }

  fn signal(&mut self, reaction: &str) {
    let target = match reaction {
      | "Note" => Reaction::Note,
      | "Ignore" => Reaction::Ignore,
      | "Switch" => Reaction::Switch,
      | "Stop" => Reaction::Stop,
      | "FailDuringRecovery" => Reaction::Crash,
      | _ => panic!("unexpected reaction {reaction}"),
    };
    let watched = &self.fixture.watched;
    let start = self.signals * (watched.len() / 2);
    let index = watched[start..].iter().position(|(_, reaction)| *reaction == target).expect("watch");
    self.fixture.stop_watched(start + index);
    self.signals += 1;
  }

  fn step(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Signal" => self.signal(&pick::<Constructor>(step, "reaction").tag),
      | "Send" => {
        let kind = match pick::<Constructor>(step, "kind").tag.as_str() {
          | "Read" => Kind::Read,
          | "Persist" => Kind::Persist,
          | "BatchPersist" => Kind::Batch,
          | other => panic!("unknown command {other}"),
        };
        self.sent += 1;
        self.fixture.send(&self.child, kind, self.sent);
      },
      | "Recover" | "Store" => self.fixture.answer(Answer::Accept),
      | "FailRecovery" | "FailWrite" => self.fixture.answer(Answer::Fail),
      | "Reject" => self.fixture.answer(Answer::Reject),
      | "Restart" => {
        let kit = &self.fixture.kit;
        ManualTime::from_system(kit.system()).time_passes(Duration::from_secs(2));
        run_until_idle(kit);
        self.fixture.answer(Answer::Accept);
      },
      | other => panic!("unexpected action {other}"),
    }
  }

  fn observe(&self) -> Observed {
    let log = self.fixture.log.entries.lock().expect("log").clone();
    let lost = self.lost.lock().expect("lost");
    let failures = self.failures.lock().expect("failures");
    let recovered = self.recovered.load(Ordering::Acquire);
    let (failure, failure_signals_delivered) = match failures.as_slice() {
      | [] => ("NoFailure", notifications(&log)),
      | [(cause, before)] => (failure_name(cause, recovered), *before),
      | _ => panic!("multiple child failures"),
    };
    let phase = if self.fixture.has_stopped(&self.child) {
      if failures.is_empty() {
        "Stopped"
      } else {
        "Failed"
      }
    } else if !recovered {
      "Recovering"
    } else if self.fixture.journal.is_waiting() {
      "Persisting"
    } else if self.restarting.load(Ordering::Acquire) {
      "BackingOff"
    } else if self.resume_batch && failure_signals_delivered > 0 {
      "Resumed"
    } else {
      "Ready"
    };
    Observed {
      phase: phase.into(),
      failure: failure.into(),
      failure_signals_delivered,
      handler_error_logged: log.iter().any(|e| e.what.ends_with("logged")),
      log,
      journal: self.fixture.journal.stored_ids(),
      unhandled: lost.iter().filter(|what| **what == "unhandled").count(),
      dead_letters: lost.iter().filter(|what| **what == "dead letter").count(),
    }
  }
}

#[derive(Default)]
pub(super) struct SignalsDriver(Option<Running>);

impl ItfReplayDriver for SignalsDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Running::start(pick(step, "mode")));
    } else {
      self.0.as_mut().expect("started").step(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observed> {
    Ok(self.0.as_ref().expect("started").observe())
  }
}

impl Driver for SignalsDriver {
  type State = Observed;
  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }
  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for SignalsDriver {}

impl State<SignalsDriver> for Observed {
  fn from_driver(driver: &SignalsDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}
