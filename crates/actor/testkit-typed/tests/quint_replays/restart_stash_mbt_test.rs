// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `restart_stash.qnt` on a supervised actor in a running system.
//!
//! The replay drives the system on its own thread and stops only when nothing
//! is left to run, so it sees what each action did without waiting. The clock
//! is manual: the backoff ends only in `restart` and `restartStopped`. The
//! messages that wait in the stash cannot be seen from outside; the
//! `restart` that hands them out shows them.

use std::{
  io, result,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef, actor_system::ActorSystem, dead_letter::DeadLetter,
    supervision::ActorError, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  eventstream::DeadLetter as TypedDeadLetter,
  stash::StashBuffer,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/restart_stash_contract.qnt";
const STEPS: usize = 8;
const BACKOFF: Duration = Duration::from_millis(100);
const OTHER_FAILURE: &str = "a failure the supervisor does not name";

/// A signal, and the behavior that got it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Sent {
  name: String,
  to: i64,
}

/// Where a message ended, as the spec lists it.
#[derive(Deserialize)]
struct End {
  id: i64,
  at: String,
}

/// The variables of the spec that the actor and its system show.
#[derive(Deserialize)]
struct Variables {
  ends: Vec<End>,
  signals: Vec<Sent>,
  starts: i64,
  stopped: bool,
  cause: String,
}

impl From<Variables> for Observed {
  /// Reads `ends` as the spec's `handled`, `unhandled` and `dead` do.
  fn from(variables: Variables) -> Self {
    let Variables { ends, signals, starts, stopped, cause } = variables;
    let ended_at = |place| ends.iter().filter(|end| end.at == place).map(|end| end.id).collect();
    Self {
      handled: ended_at("handled"),
      unhandled: ended_at("unhandled"),
      dead: ended_at("dead"),
      signals,
      starts,
      stopped,
      cause,
    }
  }
}

/// What the actor and its system show, and the spec's state says.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "Variables")]
struct Observed {
  handled: Vec<i64>,
  unhandled: Vec<i64>,
  dead: Vec<i64>,
  signals: Vec<Sent>,
  starts: i64,
  stopped: bool,
  cause: String,
}

#[derive(Clone, Debug)]
struct Input {
  id: i64,
  kind: &'static str,
}

#[derive(Default)]
struct Record {
  observed: Observed,
  /// The messages a behavior left unhandled. The behavior takes a message by
  /// value, so the event that reports it does not carry it.
  declined: Vec<i64>,
  /// Whether the next start answers `stopped`.
  starts_as_stopped: bool,
}

#[derive(Clone, Default)]
struct SharedRecord(Arc<Mutex<Record>>);

impl SharedRecord {
  fn lock(&self) -> MutexGuard<'_, Record> {
    self.0.lock().expect("no panic holds the record")
  }

  /// The supervised actor.
  fn supervised(&self) -> Behavior<Input> {
    let record = self.clone();
    let strategy = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0);
    Behaviors::with_stash(1, move |stash| {
      let starts_as_stopped = {
        let mut record = record.lock();
        record.observed.starts += 1;
        record.starts_as_stopped
      };
      if starts_as_stopped {
        Behaviors::stopped()
      } else {
        record.behavior(1, stash)
      }
    })
    .on_failure::<TestException>(strategy)
  }

  /// The behavior `number` of one start; 0 is the one that takes the messages
  /// a behavior unstashes itself, and -1 the one that 0 unstashes into.
  fn behavior(&self, number: i64, stash: StashBuffer<Input>) -> Behavior<Input> {
    let (record, signalled) = (self.clone(), self.clone());
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Input>, input: Input| record.handle(ctx, number, &stash, input),
      move |_ctx, signal: &Signal| {
        let name = match signal {
          | Signal::PreRestart => "PreRestart",
          | Signal::PostStop => "PostStop",
          | _ => return Ok(Behaviors::unhandled()),
        };
        signalled.lock().observed.signals.push(Sent { name: name.to_owned(), to: number });
        Ok(Behaviors::same())
      },
    )
  }

  fn handle(
    &self,
    ctx: &mut dyn ActorContext<Input>,
    number: i64,
    stash: &StashBuffer<Input>,
    input: Input,
  ) -> result::Result<Behavior<Input>, ActorError> {
    if input.kind == "decline" {
      self.lock().declined.push(input.id);
      return Ok(Behaviors::unhandled());
    }
    if number > 0 {
      self.lock().observed.handled.push(input.id);
    }
    match input.kind {
      | "work" => Ok(Behaviors::same()),
      | "become" => Ok(self.behavior(number + 1, stash.clone())),
      | "stop" => Ok(Behaviors::stopped()),
      | "fail" => Err(ActorError::from(TestException::new("fail"))),
      | "nested" | "deep" => {
        let kind = if input.kind == "deep" { "nested" } else { "fail" };
        stash.stash(Input { id: input.id, kind });
        Ok(stash.unstash_all(ctx, self.behavior(if number > 0 { 0 } else { number - 1 }, stash.clone())))
      },
      | _ => Err(ActorError::custom(OTHER_FAILURE)),
    }
  }

  /// Records the dead letters and the unhandled messages that `system`
  /// publishes, on the thread that publishes them.
  fn listen(&self, system: &ActorSystem) {
    let (letters, unhandled) = (self.clone(), self.clone());
    let subscribe = |name, class, record: Box<dyn Fn(Message) + Send + Sync>| {
      let listener = system.downgrade().function_ref(name, move |_: Option<&ClassicActorRef>, event| record(event));
      assert!(system.event_stream().subscribe(Some(listener), class), "the system publishes to `{name}`");
    };
    subscribe(
      "dead-letters",
      EventClass::of::<DeadLetter>(),
      Box::new(move |event| {
        let letter = event.downcast_ref::<DeadLetter>().expect("a dead letter").clone();
        let id = TypedDeadLetter::from_classic(letter).with_message(|input: &Input| input.id);
        letters.lock().observed.dead.extend(id);
      }),
    );
    subscribe(
      "unhandled-messages",
      EventClass::of::<UnhandledMessage>(),
      Box::new(move |_event| {
        let mut record = unhandled.lock();
        let id = record.declined[record.observed.unhandled.len()];
        record.observed.unhandled.push(id);
      }),
    );
  }

  /// Spawns and watches the supervised actor, and passes every message on.
  fn parent(&self) -> Behavior<Input> {
    let record = self.clone();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Input>| {
      let actor = ctx.spawn(record.supervised(), "supervised");
      ctx.watch(&actor);
      let record = record.clone();
      Behaviors::receive_with_signal(
        move |_ctx, input: Input| {
          actor.tell(input);
          Behaviors::same()
        },
        move |_ctx, signal: &Signal| {
          let mut record = record.lock();
          record.observed.stopped |= signal.terminated().is_some();
          if let Signal::ChildFailed(failed) = signal {
            record.observed.cause = cause_of(failed.cause().message().unwrap_or_default()).to_owned();
          }
          Behaviors::same()
        },
      )
    })
  }
}

/// Names the cause that the parent sees, as the spec does.
fn cause_of(text: &str) -> &'static str {
  match text {
    | "fail" | OTHER_FAILURE => "failure",
    | layer if layer.starts_with('[') && layer.contains("] when unstashing in [") => "unstash",
    | _ => "text",
  }
}

struct Run {
  _kit: ActorTestKit,
  time: ManualTime,
  parent: ActorRef<Input>,
  record: SharedRecord,
  sent: i64,
}

impl Run {
  fn start() -> Self {
    let kit = ActorTestKit::with_setup("RestartStashReplay", ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let record = SharedRecord::default();
    record.lock().observed.cause = "none".to_owned();
    record.listen(kit.system().classic());
    let parent = kit.spawn(record.parent());
    let run = Self { _kit: kit, time, parent, record, sent: 0 };
    run.settle(Duration::ZERO);
    run
  }

  /// Moves the clock by `amount` and runs the system until nothing is left.
  fn settle(&self, amount: Duration) {
    self.time.time_passes(amount);
    self.time.time_passes(Duration::ZERO);
  }

  fn tell(&mut self, kind: &'static str) {
    self.sent += 1;
    self.parent.tell(Input { id: self.sent, kind });
    self.settle(Duration::ZERO);
  }

  fn restart(&self, starts_as_stopped: bool) {
    self.record.lock().starts_as_stopped = starts_as_stopped;
    self.settle(BACKOFF);
  }
}

#[derive(Default)]
struct RestartStash(Option<Run>);

impl ReplayDriver for RestartStash {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(Run::start());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "tellWork" => run.tell("work"),
      | "tellBecome" => run.tell("become"),
      | "tellDecline" => run.tell("decline"),
      | "tellStop" => run.tell("stop"),
      | "tellFail" => run.tell("fail"),
      | "tellEscape" => run.tell("escape"),
      | "tellNested" => run.tell("nested"),
      | "tellDeep" => run.tell("deep"),
      | "restart" => run.restart(false),
      | "restartStopped" => run.restart(true),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RestartStash {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<RestartStash> for Observed {
  fn from_driver(driver: &RestartStash) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(run.record.lock().observed.clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(RestartStash::default());
  let gen_config = RunConfig {
    spec: SPEC.to_owned(),
    main: None,
    init: Some(init.to_owned()),
    step: None,
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_owned(),
  };
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config { test_name: format!("restart_stash {init}"), gen_config }),
        recorder,
      )
    } else {
      run_test(recorder, Config { test_name: format!("restart_stash {init}"), gen_config })
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.divergences);
  let expected = [
    "init",
    "restart",
    "restartStopped",
    "tellBecome",
    "tellDecline",
    "tellDeep",
    "tellEscape",
    "tellFail",
    "tellNested",
    "tellStop",
    "tellWork",
  ];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the actor, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_rejects_each_mutant() {
  // The action, and the fields that differ after it.
  type Way = (&'static str, &'static [&'static str]);
  let expected: [(&str, &[Way]); 7] = [
    // Only the actor sends the rest of the stash to the dead letters.
    ("initDropsTheRest", &[("restart", &["dead"]), ("restartStopped", &["dead"])]),
    // Only the actor publishes the message that it leaves unhandled.
    ("initSilentUnhandled", &[("restart", &["unhandled"])]),
    // Only the actor sends `PostStop` to the behavior that failed.
    ("initForgetsTheFailedBehavior", &[("restart", &["signals"])]),
    // The model sends the signal to the behavior of the innermost unstash.
    ("initSignalsTheInnermost", &[("tellDeep", &["signals"]), ("restart", &["signals"])]),
    // Only the actor restarts after a failure inside its own unstash. In a
    // restart both give up, and the model shows the parent a text.
    ("initLosesTheType", &[("tellNested", &["cause", "signals", "stopped"]), ("restart", &["cause"])]),
    // Only the model restarts after a failure two unstashes deep.
    (
      "initSeesEveryLayer",
      &[("tellDeep", &["cause", "signals", "stopped"]), ("restart", &["cause", "signals", "stopped"])],
    ),
    // The model shows the parent the layer of a single unstash.
    ("initKeepsTheLayer", &[("restart", &["cause"])]),
  ];
  for (mutant, ways) in expected {
    let found = replay(mutant).divergences;
    let listed = |(action, fields): &Divergence| ways.iter().any(|way| way.0 == action && way.1 == fields);
    assert!(!found.is_empty(), "`{mutant}` agrees with the actor");
    let unexpected: Vec<_> = found.iter().filter(|way| !listed(way)).collect();
    assert!(unexpected.is_empty(), "`{mutant}` diverges at {unexpected:?}, but only {ways:?} show its broken rule");
  }
}
