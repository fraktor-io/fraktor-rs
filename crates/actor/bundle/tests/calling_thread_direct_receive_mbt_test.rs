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

//! Replays the direct receives of `../kernel/specs/impl/calling_thread_dispatch_impl.qnt`
//! that meet a run of another thread, on a real actor of the calling-thread
//! dispatcher (#3283).
//!
//! The target's `receive` stops at a gate for each message, so the replay holds
//! a real run, and with it the actor's `ctdLock`, on a thread of its own while a
//! second thread calls `TestActorRef.receive`'s kernel entry. `process` and
//! `completeDirectReceive` open the gate for one message. Every compared value
//! is read from the actor or from the thread of the direct receive.

mod support {
  mod replay_trail;
  mod replay_walks;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use replay_walks::walks;
}

use std::cell::RefCell;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, walks, Compared, Differences, Fields, Trail};

const MODEL: (&str, &str, &str) =
  ("../kernel/specs/impl/calling_thread_dispatch_impl.qnt", "calling_thread_dispatch", "0x3283");
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (40, 14);
const ECHO: i64 = 10;
/// How long a step of the system may take before the replay gives up.
const LIMIT: Duration = Duration::from_secs(5);
/// How long a direct receive has to show that it does not wait.
const GRACE: Duration = Duration::from_millis(30);

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  processed: Vec<i64>,
  /// The thread whose direct receive waits, `"none"` without one.
  direct_waiter: String,
  direct_panicked: bool,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("processed", format!("{:?}", self.processed)),
      ("directWaiting", (self.direct_waiter != "none").to_string()),
      ("directPanicked", self.direct_panicked.to_string()),
    ]
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Mark {
  Entered(i64),
  Handled(i64),
}

/// Stops at the gate with each number, then tells itself `number + ECHO` for an
/// odd number below `ECHO`, and records the number.
struct Target {
  processed: Arc<Mutex<Vec<i64>>>,
  marks: Sender<Mark>,
  gate: Arc<Mutex<Receiver<()>>>,
}

impl Actor for Target {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(&number) = message.downcast_ref::<i64>() else {
      return Ok(());
    };
    // A replay that has ended closes both channels, and the target runs on.
    if self.marks.send(Mark::Entered(number)).is_ok() {
      let opened = self.gate.lock().unwrap().recv_timeout(dilated(LIMIT));
      assert_ne!(opened, Err(RecvTimeoutError::Timeout), "the replay opens the gate");
    }
    if echoes(number) {
      context.self_ref().tell(number + ECHO, context.self_ref());
    }
    self.processed.lock().unwrap().push(number);
    // Nobody reads the mark once the replay has ended.
    self.marks.send(Mark::Handled(number)).unwrap_or(());
    Ok(())
  }
}

fn echoes(number: i64) -> bool {
  number < ECHO && number % 2 == 1
}

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// A direct receive on a thread of its own.
struct DirectReceive {
  thread: JoinHandle<()>,
  /// Whether the call panicked, once it is over.
  panicked: Receiver<bool>,
}

struct Bench {
  // Dropped first: the gate then lets every held handler go.
  gate: Option<Sender<()>>,
  marks: Receiver<Mark>,
  processed: Arc<Mutex<Vec<i64>>>,
  target: ActorRef,
  /// The number whose handler stops at the gate inside the run of `sender`.
  held: Option<i64>,
  sender: Option<JoinHandle<()>>,
  direct: Option<DirectReceive>,
  direct_panicked: bool,
  spec: FraktorSpec,
}

impl Bench {
  fn new() -> Self {
    let mut spec = FraktorSpec::new("CallingThreadDirectReceiveMbt");
    let processed = Arc::new(Mutex::new(Vec::new()));
    let (mark_sender, marks) = channel();
    let (gate, gate_receiver) = channel();
    let gate_receiver = Arc::new(Mutex::new(gate_receiver));
    let numbers = Arc::clone(&processed);
    let props = Props::new(move || Target {
      processed: Arc::clone(&numbers),
      marks: mark_sender.clone(),
      gate: Arc::clone(&gate_receiver),
    });
    let target = spec.system_mut().actor_of(props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID));
    spec.system_mut().run_until_idle();
    Self {
      gate: Some(gate),
      marks,
      processed,
      target,
      held: None,
      sender: None,
      direct: None,
      direct_panicked: false,
      spec,
    }
  }

  fn expect_mark(&self, mark: &Mark) {
    let found = self.marks.recv_timeout(dilated(LIMIT));
    assert_eq!(found.as_ref(), Ok(mark), "the target reaches the next point of its handler");
  }

  /// Lets the handler of `number` go to its end.
  fn open_gate(&self, number: i64) {
    self.gate.as_ref().expect("the gate is there until the replay ends").send(()).expect("the target waits");
    self.expect_mark(&Mark::Handled(number));
  }

  /// Sends from a thread of its own, which then runs the actor and stops in its handler.
  fn send(&mut self, number: i64) {
    let target = self.target.clone();
    self.sender = Some(thread::spawn(move || target.tell(number, target.no_sender())));
    self.expect_mark(&Mark::Entered(number));
    self.held = Some(number);
  }

  /// Ends the held handler. The run goes on to the message that it sent to its own actor.
  fn process(&mut self) {
    let number = self.held.take().expect("the run has a message to handle");
    self.open_gate(number);
    if echoes(number) {
      self.expect_mark(&Mark::Entered(number + ECHO));
      self.held = Some(number + ECHO);
    }
  }

  fn finish_run(&mut self) {
    self.sender.take().expect("a thread runs the actor").join().expect("the sending thread ends");
  }

  /// Calls the direct receive while the run of another thread stops in its handler.
  fn request_direct_receive(&mut self, number: i64) {
    assert!(self.held.is_some(), "the direct receive meets a run");
    let (target, sender) = (self.target.clone(), self.spec.system().dead_letters());
    let system = self.spec.system().downgrade();
    let (panicked_sender, panicked) = channel();
    let thread = thread::spawn(move || {
      let result = catch_unwind(AssertUnwindSafe(|| system.receive_directly(&target, Message::new(number), sender)));
      // Nobody reads the answer once the replay has ended.
      panicked_sender.send(result.is_err()).unwrap_or(());
    });
    match panicked.recv_timeout(dilated(GRACE)) {
      | Err(RecvTimeoutError::Timeout) => self.direct = Some(DirectReceive { thread, panicked }),
      | ended => {
        self.direct_panicked = ended.expect("the direct receive tells how it ended");
        thread.join().expect("the thread of the direct receive ends");
      },
    }
  }

  /// The waiting direct receive got the actor after the run: lets its handler go.
  fn complete_direct_receive(&mut self, number: i64) {
    self.expect_mark(&Mark::Entered(number));
    self.open_gate(number);
    let direct = self.direct.take().expect("a direct receive waits");
    self.direct_panicked = direct.panicked.recv_timeout(dilated(LIMIT)).expect("the direct receive returns");
    direct.thread.join().expect("the thread of the direct receive ends");
  }

  fn observe(&self) -> Observed {
    Observed {
      processed: self.processed.lock().unwrap().clone(),
      direct_waiter: String::from(if self.direct.is_some() { "waiting" } else { "none" }),
      direct_panicked: self.direct_panicked,
    }
  }
}

/// Lets every held thread go, for a replay that stops inside a run.
impl Drop for Bench {
  fn drop(&mut self) {
    drop(self.gate.take());
    let threads = self.sender.take().into_iter().chain(self.direct.take().map(|direct| direct.thread));
    for thread in threads {
      if thread.join().is_err() {
        eprintln!("a thread of the replay panicked");
      }
    }
  }
}

struct DirectReceiveDriver {
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
  /// The number of the direct receive that was asked for last.
  direct: i64,
}

impl DirectReceiveDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    Self { trail, bench: None, direct: 0 }
  }
}

impl State<DirectReceiveDriver> for Compared<Observed> {
  fn from_driver(driver: &DirectReceiveDriver) -> QuintResult<Self> {
    let bench = driver.bench.as_ref().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    Ok(Self::observed(bench.observe(), &driver.trail))
  }
}

fn picked(step: &dyn StepView, name: &str) -> QuintResult<i64> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(i64::deserialize(value.clone())?)
}

impl ReplayDriver for DirectReceiveDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    if step.action_taken() == "init" {
      self.bench = Some(Bench::new());
      return Ok(());
    }
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    match step.action_taken() {
      | "send" => bench.send(picked(step, "m")?),
      | "process" => bench.process(),
      | "finishRun" => bench.finish_run(),
      | "requestDirectReceive" | "mutantDirectReceivePanics" => {
        self.direct = picked(step, "direct")?;
        bench.request_direct_receive(self.direct);
      },
      | "completeDirectReceive" => bench.complete_direct_receive(self.direct),
      | "idle" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DirectReceiveDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays walks that take the steps of the action `step`.
fn replay(step: &str) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = DirectReceiveDriver::new(Rc::clone(&trail));
  let config = walks(MODEL, step, WALKS);
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_receive_waits_as_the_quint_spec_does() {
  let (steps, differences) = replay("stepDirectReceive");
  assert!(steps > WALKS.0, "the walks take steps");
  assert_eq!(differences, Differences::new(), "the direct receive follows the model");
}

/// #3283: the model takes the premature panic, and the kernel waits instead.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn direct_receive_rejects_the_premature_panic() {
  let (_, differences) = replay("stepMutantDirectReceivePanics");
  let found = [("directWaiting", "false", "true"), ("directPanicked", "true", "false")];
  assert_eq!(differences, differences_after("mutantDirectReceivePanics", &found));
}
