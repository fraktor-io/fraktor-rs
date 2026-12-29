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

//! Replays `crates/actor/kernel/specs/interface/pipe_to_chain_contract.qnt` on a real
//! `PipeableFuture`, whose dispatcher keeps each task until the walk
//! lets it run.
//!
//! | spec | the walk |
//! |---|---|
//! | `succeed`, `failTheFuture` | the work ends, and its last poll runs |
//! | `refuseNext` | the dispatcher will refuse the first send of that poll |
//! | `sendToFirst`, `sendToSecond`, `sendAside` | the dispatcher runs the task of that send |

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::any::type_name;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::mem;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::pipe;
use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/pipe_to_chain_contract.qnt";
const SEED: &str = "0x9170";
const SAMPLES: usize = 40;
const STEPS: usize = 8;
const VALUE: u64 = 42;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Recipient {
  First,
  Second,
  Aside,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Content {
  Value,
  Failure,
  Refusal,
}

/// Where one send of the model is, by the name of its variant.
#[derive(Deserialize)]
struct Stage {
  tag: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Received {
  recipient: Recipient,
  content: Content,
}

/// `State` of the model.
#[derive(Deserialize)]
struct Modelled {
  first: Stage,
  second: Stage,
  aside: Stage,
  received: Vec<Received>,
}

/// What a user sees of both sides: how many sends wait for the dispatcher, and what arrived.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(from = "Modelled")]
struct Observed {
  waiting: usize,
  received: Vec<Received>,
}

impl From<Modelled> for Observed {
  fn from(model: Modelled) -> Self {
    let sends = [model.first, model.second, model.aside];
    Self { waiting: sends.iter().filter(|send| send.tag == "Asked").count(), received: model.received }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let received = self.received.iter().map(|Received { recipient, content }| format!("{recipient:?} {content:?}"));
    vec![("waiting", self.waiting.to_string()), ("received", received.collect::<Vec<_>>().join(", "))]
  }
}

/// The state variable of the model.
#[derive(Debug, Deserialize)]
struct Seen {
  state: Observed,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    self.state.fields()
  }
}

/// The failure of the work.
#[derive(Debug)]
struct Broken;

impl fmt::Display for Broken {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("broken")
  }
}

impl Error for Broken {}

/// The dispatcher. It keeps what it takes for the walk.
#[derive(Default)]
struct Held {
  tasks: Mutex<VecDeque<Runnable>>,
  refuses_next: Mutex<bool>,
}

impl Held {
  fn first(&self) -> MbtResult<Runnable> {
    Ok(self.tasks.lock().unwrap().pop_front().ok_or_else(|| io::Error::other("the dispatcher has no task"))?)
  }
}

impl TaskExecutor for Held {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    let task = Runnable::from_boxed(task);
    if mem::take(&mut *self.refuses_next.lock().unwrap()) {
      return Err(RejectedExecution::new(task).into());
    }
    self.tasks.lock().unwrap().push_back(task);
    Ok(())
  }
}

/// How the work ends, and who waits for that.
#[derive(Default)]
struct Work {
  outcome: Option<Result<u64, Broken>>,
  waker: Option<Waker>,
}

struct Walk {
  /// Keeps the recipients.
  _system: ActorSystem,
  work: Arc<Mutex<Work>>,
  dispatcher: Arc<Held>,
  refuses_next: bool,
  /// The send of each recipient that the dispatcher has.
  sends: BTreeMap<Recipient, Runnable>,
  received: Arc<Mutex<Vec<Received>>>,
}

impl Walk {
  fn new() -> Self {
    let mut system = ActorSystem::new("PipeToChain", Arc::new(ChannelBoundary::new()));
    let received = Arc::new(Mutex::new(Vec::new()));
    let [first, second, aside] = [Recipient::First, Recipient::Second, Recipient::Aside].map(|recipient| {
      let received = Arc::clone(&received);
      system.function_ref(&format!("{recipient:?}"), move |_: Option<&ActorRef>, message: Message| {
        received.lock().unwrap().push(Received { recipient, content: content_of(&message) });
      })
    });
    let work = Arc::new(Mutex::new(Work::default()));
    let ends = Arc::clone(&work);
    let future = poll_fn(move |context| {
      let mut work = ends.lock().unwrap();
      let Some(outcome) = work.outcome.take() else {
        work.waker = Some(context.waker().clone());
        return Poll::Pending;
      };
      Poll::Ready(outcome)
    });
    let dispatcher = Arc::new(Held::default());
    let piped = pipe(future, Arc::clone(&dispatcher) as Arc<dyn TaskExecutor>);
    let none = first.no_sender();
    drop(piped.clone().pipe_to(&first, none.clone()).pipe_to(&second, none.clone()));
    drop(piped.to(&aside, none));
    Self { _system: system, work, dispatcher, refuses_next: false, sends: BTreeMap::new(), received }
  }

  /// Ends the work, and runs the poll that finds it so. The sends that the dispatcher has
  /// then belong to the recipients in the order in which they were asked for.
  fn end(&mut self, outcome: Result<u64, Broken>) -> MbtResult {
    let waker = {
      let mut work = self.work.lock().unwrap();
      work.outcome = Some(outcome);
      work.waker.take()
    };
    waker.ok_or_else(|| io::Error::other("nothing waits for the work"))?.wake();
    let poll = self.dispatcher.first()?;
    *self.dispatcher.refuses_next.lock().unwrap() = self.refuses_next;
    poll.run();
    let next = if self.refuses_next { Recipient::Second } else { Recipient::First };
    self.keep(&[next, Recipient::Aside]);
    Ok(())
  }

  fn send(&mut self, recipient: Recipient) -> MbtResult {
    let send = self.sends.remove(&recipient);
    send.ok_or_else(|| io::Error::other(format!("no send to {recipient:?} waits")))?.run();
    self.keep(&[Recipient::Second]);
    Ok(())
  }

  fn keep(&mut self, recipients: &[Recipient]) {
    let mut tasks = self.dispatcher.tasks.lock().unwrap();
    for recipient in recipients {
      if let Some(task) = tasks.pop_front() {
        self.sends.insert(*recipient, task);
      }
    }
  }

  fn observed(&self) -> Observed {
    let waiting = self.sends.len() + self.dispatcher.tasks.lock().unwrap().len();
    Observed { waiting, received: self.received.lock().unwrap().clone() }
  }
}

fn content_of(message: &Message) -> Content {
  if let Some(value) = message.downcast_ref::<u64>() {
    assert_eq!(*value, VALUE);
    return Content::Value;
  }
  let status = message.downcast_ref::<Status>().expect("a value or a status");
  assert!(status.is_failure());
  match status.cause().expect("a failure has a cause").is::<Broken>() {
    | true => Content::Failure,
    | false => {
      assert_eq!(status.cause_type(), Some(type_name::<RejectedExecution>()));
      Content::Refusal
    },
  }
}

struct ChainDriver {
  walk: Option<Walk>,
  trail: Rc<RefCell<Trail>>,
}

impl State<ChainDriver> for Compared<Seen> {
  fn from_driver(driver: &ChainDriver) -> MbtResult<Self> {
    let walk = driver.walk.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    Ok(Self::observed(Seen { state: walk.observed() }, &driver.trail))
  }
}

impl ReplayDriver for ChainDriver {
  type State = Compared<Seen>;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.walk = Some(Walk::new());
      return Ok(());
    }
    let walk = self.walk.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    match action {
      | "succeed" | "mutantSecondDoesNotWait" | "mutantRefusalIsForgotten" | "mutantAsideWaits" => walk.end(Ok(VALUE)),
      | "failTheFuture" => walk.end(Err(Broken)),
      | "refuseNext" => {
        walk.refuses_next = true;
        Ok(())
      },
      | "sendToFirst" | "mutantSecondGetsNothing" => walk.send(Recipient::First),
      | "sendToSecond" => walk.send(Recipient::Second),
      | "sendAside" => walk.send(Recipient::Aside),
      | "rest" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ChainDriver {
  type State = Compared<Seen>;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`, and returns where the chain leaves them.
fn replay(step: &str, mode: ReplayMode) -> Differences {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = ChainDriver { walk: None, trail: Rc::clone(&trail) };
  let config = Config {
    test_name: format!("pipe_to_chain {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("pipe_to_chain_contract".to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, SAMPLES * (STEPS + 1), "{step}: every walk is replayed");
  differences
}

fn follows_the_model(mode: ReplayMode) {
  assert_eq!(replay("step", mode), Differences::new());
}

/// Each broken version differs in the sends that wait for the dispatcher, at its own action.
fn leaves_every_broken_model(mode: ReplayMode) {
  let waiting = [
    ("SecondDoesNotWait", &[("waiting", "3", "2")][..]),
    ("SecondGetsNothing", &[("waiting", "0", "1"), ("waiting", "1", "2")]),
    ("RefusalIsForgotten", &[("waiting", "1", "2")]),
    ("AsideWaits", &[("waiting", "1", "2")]),
  ];
  for (mutant, found) in waiting {
    let differences = replay(&format!("mutantStep{mutant}"), mode);
    assert_eq!(differences, differences_after(&format!("mutant{mutant}"), found), "{mutant}");
  }
}

#[test]
fn a_chain_of_pipes_sends_as_in_the_cached_walks() {
  follows_the_model(ReplayMode::Cache);
}

#[test]
fn a_chain_of_pipes_leaves_every_cached_broken_walk() {
  leaves_every_broken_model(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/pipe-to-chain.json"]
fn a_chain_of_pipes_sends_as_in_the_model() {
  follows_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/pipe-to-chain-mutants.json"]
fn a_chain_of_pipes_leaves_every_broken_model() {
  leaves_every_broken_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
