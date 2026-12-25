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

//! Replays `pipe_to_self_panic.qnt` on a supervised actor in a running system.
//!
//! The replay drives the system on its own thread and stops only when nothing
//! is left to run. The gate of each piped future decides whether its next poll
//! is ready or panics; a task on the actor's dispatcher makes that poll.

use std::{
  collections::BTreeSet,
  future::poll_fn,
  io,
  panic::panic_any,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, dead_letter::DeadLetter},
  event::EventClass,
};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::{ActorContext, PipedFailure},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Divergence, Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../typed/specs/interface/pipe_to_self_panic_contract.qnt";
const STEPS: usize = 8;

/// Fields of the spec's state that the actor and its system show.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  handled: Vec<i64>,
  starts: i64,
  dead: i64,
}

/// What a piped future does at its next poll.
#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
  Ready,
  Panic,
}

/// Decides the end of a piped future, whose polls wait until it opens.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<(Option<End>, Option<Waker>)>>);

impl Gate {
  fn lock(&self) -> MutexGuard<'_, (Option<End>, Option<Waker>)> {
    self.0.lock().expect("no panic holds the gate")
  }

  fn has_waker(&self) -> bool {
    self.lock().1.is_some()
  }

  fn open(&self, end: End) {
    let waker = {
      let mut slot = self.lock();
      slot.0 = Some(end);
      slot.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn poll(&self, context: &Context<'_>) -> Poll<End> {
    let mut slot = self.lock();
    if let Some(end) = slot.0 {
      return Poll::Ready(end);
    }
    let previous = slot.1.replace(context.waker().clone());
    drop(slot);
    drop(previous);
    Poll::Pending
  }
}

#[derive(Clone)]
enum Command {
  Pipe(i64, Gate),
  Result(i64),
  Stop,
}

#[derive(Clone, Default)]
struct SharedObserved {
  observed: Arc<Mutex<Observed>>,
  stopped: Arc<AtomicBool>,
}

impl SharedObserved {
  fn lock(&self) -> MutexGuard<'_, Observed> {
    self.observed.lock().expect("no panic holds the record")
  }

  fn total_outcomes(&self) -> usize {
    let obs = self.lock();
    obs.handled.len() + usize::try_from(obs.dead).unwrap_or(0)
  }

  fn supervised(&self) -> Behavior<Command> {
    let observed = self.clone();
    Behaviors::setup(move |_ctx| {
      observed.lock().starts += 1;
      let on_msg = observed.clone();
      let on_sig = observed.clone();
      Behaviors::receive_with_signal(
        move |ctx: &mut dyn ActorContext<Command>, command: Command| match command {
          | Command::Pipe(number, gate) => {
            let future = async move {
              if poll_fn(|context| gate.poll(context)).await == End::Panic {
                panic_any(TestException::new("the future panics"));
              }
              Ok::<i64, ()>(number)
            };
            ctx.pipe_to_self(future, move |result| match result {
              | Err(PipedFailure::Panicked(_)) => Command::Result(-number),
              | _ => Command::Result(number),
            });
            Behaviors::same()
          },
          | Command::Result(number) => {
            on_msg.lock().handled.push(number);
            Behaviors::same()
          },
          | Command::Stop => Behaviors::stopped(),
        },
        move |_ctx, signal| match signal {
          | Signal::PostStop => {
            on_sig.stopped.store(true, Ordering::SeqCst);
            Behaviors::same()
          },
          | _ => Behaviors::unhandled(),
        },
      )
    })
    .on_failure::<TestException>(SupervisorStrategy::restart())
  }
}

struct Run {
  kit: ActorTestKit,
  actor: ActorRef<Command>,
  observed: SharedObserved,
  piped: i64,
  /// The gates of the pending futures, oldest first.
  gates: Vec<Gate>,
}

impl Run {
  fn start() -> Self {
    let kit = ActorTestKit::new("PipePanicReplay");
    let observed = SharedObserved::default();
    let run = Self { actor: kit.spawn(observed.supervised()), kit, observed, piped: 0, gates: Vec::new() };
    run.listen();
    let obs = run.observed.clone();
    run.wait_until(|| obs.lock().starts == 1, "actor start");
    run
  }

  fn wait_until(&self, mut cond: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + TestKitSettings::new().dilated(Duration::from_secs(5));
    let weak = self.kit.system().classic().downgrade();
    while !cond() {
      if weak.run_one() {
        continue;
      }
      assert!(Instant::now() < deadline, "timed out waiting for {what}");
      thread::yield_now();
    }
  }

  /// Counts the dead letters on the thread that publishes them.
  fn listen(&self) {
    let (system, observed) = (self.kit.system().classic(), self.observed.clone());
    let count = move |_: Option<&ClassicActorRef>, _| observed.lock().dead += 1;
    let listener = system.downgrade().function_ref("dead-letters", count);
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()), "the stream subscribes");
  }

  fn pipe_pending(&mut self, gate: Gate) {
    self.piped += 1;
    self.actor.tell(Command::Pipe(self.piped, gate.clone()));
    self.wait_until(|| gate.has_waker(), "pending future first poll");
  }

  fn pipe_panicking(&mut self, gate: Gate) {
    let before = self.observed.total_outcomes();
    self.piped += 1;
    self.actor.tell(Command::Pipe(self.piped, gate));
    let obs = self.observed.clone();
    self.wait_until(|| obs.total_outcomes() == before + 1, "immediate panic delivery");
  }

  fn end(&mut self, oldest: bool, end: End) -> Result {
    let before = self.observed.total_outcomes();
    let gate = if oldest && !self.gates.is_empty() { Some(self.gates.remove(0)) } else { self.gates.pop() };
    gate.ok_or_else(|| io::Error::other("no future is pending"))?.open(end);
    let obs = self.observed.clone();
    self.wait_until(|| obs.total_outcomes() == before + 1, "future completion or dead letter");
    Ok(())
  }
}

#[derive(Default)]
struct PipePanic(Option<Run>);

impl ReplayDriver for PipePanic {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.0 = Some(Run::start());
      return Ok(());
    }
    let run = self.0.as_mut().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    match action {
      | "pipePending" => {
        let gate = Gate::default();
        run.gates.push(gate.clone());
        run.pipe_pending(gate);
      },
      | "pipePanicking" => {
        let gate = Gate::default();
        gate.open(End::Panic);
        run.pipe_panicking(gate);
      },
      | "completeOldest" => run.end(true, End::Ready)?,
      | "completeNewest" => run.end(false, End::Ready)?,
      | "panicOldest" => run.end(true, End::Panic)?,
      | "panicNewest" => run.end(false, End::Panic)?,
      | "stop" => {
        run.actor.tell(Command::Stop);
        let obs = run.observed.clone();
        run.wait_until(|| obs.stopped.load(Ordering::SeqCst), "actor stop");
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PipePanic {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<PipePanic> for Observed {
  fn from_driver(driver: &PipePanic) -> Result<Self> {
    let run = driver.0.as_ref().ok_or_else(|| io::Error::other("a walk starts with an init action"))?;
    Ok(run.observed.lock().clone())
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> Walks {
  let (recorder, walks) = Recorder::over(PipePanic::default());
  let outcome = {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(Config {
          test_name: format!("pipe_to_self_panic {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        }),
        recorder,
      )
    } else {
      run_test(
        recorder,
        Config {
          test_name: format!("pipe_to_self_panic {init}"),
          gen_config: RunConfig {
            spec: SPEC.to_string(),
            main: None,
            init: Some(init.to_owned()),
            step: None,
            max_samples: Some(SAMPLES),
            max_steps: Some(STEPS),
            seed: SEED.to_owned(),
          },
        },
      )
    }
  };
  walks.finish(outcome)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pipe_to_self_panic_matches_quint_spec() {
  let walks = replay("init");
  assert!(walks.divergences.is_empty(), "the actor diverges at {:?}", walks.divergences);
  let expected =
    ["completeNewest", "completeOldest", "init", "panicNewest", "panicOldest", "pipePanicking", "pipePending", "stop"];
  assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken rule must part from the actor, and only where that rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pipe_to_self_panic_rejects_each_mutant() {
  let ways = |ways: &[(&str, &str)]| -> BTreeSet<Divergence> {
    ways.iter().map(|(action, field)| ((*action).to_owned(), vec![(*field).to_owned()])).collect()
  };
  // Only the actor hears of the panic: it handles it, or has stopped.
  let silent =
    [("panicOldest", "handled"), ("panicNewest", "handled"), ("panicOldest", "dead"), ("panicNewest", "dead")];
  assert_eq!(replay("initSilentLaterPanic").divergences, ways(&silent), "`initSilentLaterPanic`");
  // The actor starts once and handles the panic; the mutant restarts it.
  let unwinds = BTreeSet::from([("pipePanicking".to_owned(), vec!["handled".to_owned(), "starts".to_owned()])]);
  assert_eq!(replay("initFirstPanicFailsTheActor").divergences, unwinds, "`initFirstPanicFailsTheActor`");
  let fails =
    ["panicOldest", "panicNewest"].map(|action| (action.to_owned(), vec!["handled".to_owned(), "starts".to_owned()]));
  let diverged = replay("initLaterPanicFailsTheActor").divergences;
  assert_eq!(diverged, BTreeSet::from(fails), "`initLaterPanicFailsTheActor`");
  // Only the actor hears of the other future: its result, or its panic. No
  // walk completes the oldest of two such futures after the stop.
  let gives_up = [("completeOldest", "handled"), ("completeNewest", "handled")];
  let gives_up = [&gives_up[..], &[("completeNewest", "dead")], &silent].concat();
  assert_eq!(replay("initPollerGivesUp").divergences, ways(&gives_up), "`initPollerGivesUp`");
}
