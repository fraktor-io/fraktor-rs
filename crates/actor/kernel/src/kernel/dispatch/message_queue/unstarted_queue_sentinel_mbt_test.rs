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

//! Replays `crates/actor/kernel/specs/boundary/unstarted_queue_sentinel_boundary.qnt` on a real
//! [`UnstartedQueue`] made and used on a host that answers `Some(usize::MAX)` when it is asked for
//! the calling context (#2456).
//!
//! | spec | the queue |
//! |---|---|
//! | `moveBegins` | `build_and_move` on a thread of its own, held where message 1 enters the real queue |
//! | `moveSends` | `enqueue` of message 2 on that thread, from inside the real queue |
//! | `otherSends` | `enqueue` of message 3 on another thread |
//! | `moveEnds` | the real queue lets the move go on, and the thread ends |

use crate::kernel::actor::actor_ref::ActorRef;
use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
};
use std::io;
use std::sync::mpsc::{Receiver, Sender};
use std::thread::JoinHandle;

use fraktor_actor_port::execution_host;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::*;
use crate::kernel::sync::{SetOnce, Weak};
use crate::kernel::tests::{assert_all_rejected, rejected_as_named, spawn_on_a_host_that_answers_usize_max};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/unstarted_queue_sentinel_boundary.qnt";
const SEED: &str = "0x2456";
const SAMPLES: usize = 60;
const STEPS: usize = 6;

/// How long an answer that must come may take.
const LIMIT: Duration = Duration::from_secs(10);

const KEPT: u32 = 1;
const FROM_MOVE: u32 = 2;
const FROM_OTHER: u32 = 3;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Unstarted,
  Moving,
  Settled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotSent,
  Accepted,
  Refused,
}

impl Answer {
  fn of(is_accepted: bool) -> Self {
    if is_accepted {
      Self::Accepted
    } else {
      Self::Refused
    }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  from_move: Answer,
  from_other: Answer,
  real: Vec<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// What the real queue does next with the move that it holds.
enum Order {
  SendAgain,
  GoOn,
}

/// The driver's end of the held move.
struct Held {
  entered: Receiver<()>,
  orders: Sender<Order>,
  sent_again: Receiver<bool>,
}

/// The real queue's end of the held move.
struct Gate {
  enter: Sender<()>,
  orders: Receiver<Order>,
  answer: Sender<bool>,
}

/// A real queue that holds the move while message 1 enters, and may send to its own actor there.
struct SendingReal {
  taken: Mutex<Vec<u32>>,
  gate: Mutex<Option<Gate>>,
  own: SetOnce<Weak<UnstartedQueue>>,
}

impl MessageQueue for SendingReal {
  fn enqueue_classified(&self, envelope_in: ClassifiedEnvelope) -> Result<(), Envelope> {
    let gate = self.gate.lock().unwrap().take();
    if let Some(gate) = gate {
      gate.enter.send(()).expect("the replay listens");
      // A walk that ends early drops the sender, which lets the move go on.
      while let Ok(Order::SendAgain) = gate.orders.recv() {
        let own = self.own.get().and_then(Weak::upgrade).expect("the moving queue lives");
        gate.answer.send(own.enqueue(envelope(FROM_MOVE)).is_ok()).expect("the replay listens");
      }
    }
    self.taken.lock().unwrap().push(number(&envelope_in.into_envelope()));
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    None
  }

  fn has_messages(&self) -> bool {
    self.number_of_messages() > 0
  }

  fn number_of_messages(&self) -> usize {
    self.taken.lock().unwrap().len()
  }

  fn drain(&self) -> Vec<Envelope> {
    Vec::new()
  }

  fn closes_on_drain(&self) -> bool {
    true
  }
}

/// An unstarted actor's queue that keeps message 1.
struct Start {
  queue: Arc<UnstartedQueue>,
  real: Arc<SendingReal>,
  held: Held,
  mover: Option<JoinHandle<()>>,
  from_move: Answer,
  from_other: Answer,
}

impl Start {
  fn new() -> MbtResult<Self> {
    let (enter, entered) = mpsc::channel();
    let (order, orders) = mpsc::channel();
    let (answer, sent_again) = mpsc::channel();
    let gate = Mutex::new(Some(Gate { enter, orders, answer }));
    let real = Arc::new(SendingReal { taken: Mutex::default(), gate, own: SetOnce::new() });
    let built = Arc::clone(&real);
    // The queue asks its host once, when it is made.
    let queue = on_the_host(move || {
      let build = Box::new(move || Arc::clone(&built) as Arc<dyn MessageQueue>);
      let queue = UnstartedQueue::new(build, &SpinLockFactory).with_push_timeout(dilated(Duration::from_millis(50)));
      assert!(queue.enqueue(envelope(KEPT)).is_ok(), "an unstarted queue keeps a message");
      Arc::new(queue)
    })?;
    drop(real.own.set(Box::new(Arc::downgrade(&queue))));
    let held = Held { entered, orders: order, sent_again };
    Ok(Self { queue, real, held, mover: None, from_move: Answer::NotSent, from_other: Answer::NotSent })
  }

  fn begin(&mut self) -> MbtResult {
    let queue = Arc::clone(&self.queue);
    self.mover = Some(spawn_on_a_host_that_answers_usize_max(move || {
      queue.build_and_move(
        &ActorRef::ignore(),
        || false,
        || false,
        |real, moved| real.enqueue_classified(moved),
        |_| {},
        |_| {},
      );
    }));
    Ok(self.held.entered.recv_timeout(dilated(LIMIT))?)
  }

  fn move_sends(&mut self) -> MbtResult {
    self.held.orders.send(Order::SendAgain)?;
    self.from_move = Answer::of(self.held.sent_again.recv_timeout(dilated(LIMIT))?);
    Ok(())
  }

  fn other_sends(&mut self) -> MbtResult {
    let queue = Arc::clone(&self.queue);
    self.from_other = Answer::of(on_the_host(move || queue.enqueue(envelope(FROM_OTHER)).is_ok())?);
    Ok(())
  }

  fn end(&mut self) -> MbtResult {
    self.held.orders.send(Order::GoOn)?;
    let mover = self.mover.take().ok_or_else(|| io::Error::other("no move has begun"))?;
    mover.join().map_err(|_| io::Error::other("the move panics").into())
  }

  fn phase(&self) -> Phase {
    if self.queue.is_settled() {
      Phase::Settled
    } else if self.queue.has_real() {
      Phase::Moving
    } else {
      Phase::Unstarted
    }
  }
}

/// Runs `body` to its end on a thread of the host of the model.
fn on_the_host<T: Send + 'static>(body: impl FnOnce() -> T + Send + 'static) -> MbtResult<T> {
  let thread = spawn_on_a_host_that_answers_usize_max(move || {
    assert_eq!(execution_host().context_id(), Some(usize::MAX), "the caller runs on the host of the model");
    body()
  });
  thread.join().map_err(|_| io::Error::other("a caller panics").into())
}

/// How often the walks sent while the move was held.
#[derive(Clone, Copy, Debug, Default)]
struct Walked {
  from_move: usize,
  beside_the_move: usize,
}

#[derive(Default)]
struct StartDriver {
  start: Option<Start>,
  walked: Rc<Cell<Walked>>,
}

impl State<StartDriver> for Seen {
  fn from_driver(driver: &StartDriver) -> MbtResult<Self> {
    let start = driver.start.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let state = Observed {
      phase: start.phase(),
      from_move: start.from_move,
      from_other: start.from_other,
      real: start.real.taken.lock().unwrap().clone(),
    };
    Ok(Self { state })
  }
}

impl ReplayDriver for StartDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      self.start = Some(Start::new()?);
      return Ok(());
    }
    let start = self.start.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let mut walked = self.walked.get();
    match action {
      | "moveBegins" => start.begin()?,
      | "moveSends" | "mutantMoveIsRefused" => {
        walked.from_move += 1;
        start.move_sends()?;
      },
      | "otherSends" | "mutantOtherIsRefused" => {
        walked.beside_the_move += usize::from(start.phase() == Phase::Moving);
        start.other_sends()?;
      },
      | "moveEnds" => start.end()?,
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    self.walked.set(walked);
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StartDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("unstarted_queue_sentinel_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("unstarted_queue_sentinel {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = StartDriver::default();
  let walked = Rc::clone(&driver.walked);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the unstarted queue leaves the model: {:#}", outcome.unwrap_err());
  let walked = walked.get();
  assert!(walked.from_move > 0 && walked.beside_the_move > 0, "both changed answers are walked: {walked:?}");
}

/// In the model `usize::MAX` names a context that the lock of the move keeps out, as before #2456,
/// and the send is refused. The queue keeps the message at that action.
fn rejects_each_mutant(mode: ReplayMode) {
  let from_move: fn(&Seen, &Seen) -> bool = |model, system| {
    model.state.from_move == Answer::Refused
      && system.state == Observed { from_move: Answer::Accepted, ..model.state.clone() }
  };
  let from_other: fn(&Seen, &Seen) -> bool = |model, system| {
    model.state.from_other == Answer::Refused
      && system.state == Observed { from_other: Answer::Accepted, ..model.state.clone() }
  };
  let mutants = [
    ("mutantMoveIsRefused", "mutantStepMoveIsRefused", from_move),
    ("mutantOtherIsRefused", "mutantStepOtherIsRefused", from_other),
  ];
  assert_all_rejected(mutants.map(|(mutant, step, differs)| {
    rejected_as_named(mutant, StartDriver::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
  }));
}

#[test]
fn unstarted_queue_sentinel_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn unstarted_queue_sentinel_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_sentinel_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_queue_sentinel_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
