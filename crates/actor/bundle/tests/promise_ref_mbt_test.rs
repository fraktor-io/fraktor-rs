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

//! Replays `../kernel/specs/interface/promise_ref_contract.qnt` on a real `PromiseRef` whose
//! system has a scheduler that the walk runs by hand.
//!
//! | spec | the walk |
//! |---|---|
//! | `make`, `makeWithoutTime` | calls `PromiseRef::new` with a timeout, or with zero |
//! | `send`, `sendFailure`, `sendLate` | sends a message or a failed status to the address |
//! | `expire`, `stopAddress`, `completePromise` | runs the timer, stops the address, completes the promise |
//! | `watch`, `unwatch` | an actor watches the address, or no longer does |

mod support {
  mod replay_trail;
  mod stepped_scheduler;
  mod stepped_scheduler_advance;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use stepped_scheduler::SteppedScheduler;
}

use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::error::ActorKilledError;
use fraktor_actor_kernel::kernel::actor::scheduler::{Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::promise_ref::{PromiseRef, PromiseRefError};
use fraktor_actor_kernel::kernel::routing::AskTimeoutError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::ExecutionFailure;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, SteppedScheduler, Trail};

const SPEC: &str = "../kernel/specs/interface/promise_ref_contract.qnt";
const SEED: &str = "0x7043";
const SAMPLES: usize = 100;
const STEPS: usize = 10;
const TIMEOUT: Duration = Duration::from_secs(5);
/// What the walk sends, and what the owner of the promise gives.
const SENT: &str = "sent";
const GIVEN: &str = "given";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Ending {
  Message,
  Failure,
  TimedOut,
  Killed,
  Given,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Promised {
  NotMade,
  Open,
  Completed(Ending),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Watched {
  Unregistered,
  Watching,
  Told,
}

/// `State` of the model.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  promise: Promised,
  refused: bool,
  has_name: bool,
  has_timer: bool,
  watcher: Watched,
  dead_letters: usize,
}

/// The state variable of the model.
#[derive(Debug, Deserialize)]
struct Seen {
  state: Observed,
}

impl Fields for Seen {
  /// A watcher that waits looks like none, until the address ends.
  fn fields(&self) -> Vec<(&'static str, String)> {
    let state = &self.state;
    vec![
      ("promise", format!("{:?}", state.promise)),
      ("refused", state.refused.to_string()),
      ("hasName", state.has_name.to_string()),
      ("hasTimer", state.has_timer.to_string()),
      ("told", (state.watcher == Watched::Told).to_string()),
      ("deadLetters", state.dead_letters.to_string()),
    ]
  }
}

enum Command {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

/// Watches what it is asked to, and counts the notices.
struct Watcher(Arc<Mutex<usize>>);

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Command>() {
      | Some(Command::Watch(address)) => drop(context.watch(address)?),
      | Some(Command::Unwatch(address)) => drop(context.unwatch(address)),
      | None => {
        assert!(message.is::<Terminated>());
        *self.0.lock().unwrap() += 1;
      },
    }
    Ok(())
  }
}

/// Runs each task at once, so that a step has ended when its call returns.
struct InPlace;

impl TaskExecutor for InPlace {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

struct Walk {
  system: ActorSystem,
  scheduler: Arc<SteppedScheduler>,
  watcher: ActorRef,
  notices: Arc<Mutex<usize>>,
  dead_letters: Arc<Mutex<usize>>,
  refused: bool,
  /// The address, and its task of the scheduler.
  made: Option<(PromiseRef<Message>, usize)>,
}

impl Walk {
  fn new() -> Self {
    let scheduler = SteppedScheduler::new();
    let supplied = Arc::clone(&scheduler);
    // The guardians run in place too: from a thread of their own they would start the watcher during the walk.
    let mut dispatchers = DispatchSettings::new();
    dispatchers.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let setup = ActorSystemSetup::empty()
      .with_setup(dispatchers)
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InPlace)))
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&supplied) as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup("PromiseRefMbt", Arc::new(ChannelBoundary::new()), setup);
    let (notices, dead_letters) = (Arc::<Mutex<usize>>::default(), Arc::<Mutex<usize>>::default());
    let (told, letters) = (Arc::clone(&notices), Arc::clone(&dead_letters));
    let watcher = system.actor_of(Props::new(move || Watcher(Arc::clone(&told))));
    let listener = system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
      let letter = message.downcast_ref::<DeadLetter>().expect("a dead letter");
      if letter.message().downcast_ref() == Some(&SENT) {
        *letters.lock().unwrap() += 1;
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    system.run_until_idle();
    Self { system, scheduler, watcher, notices, dead_letters, refused: false, made: None }
  }

  fn make(&mut self, timeout: Duration) {
    match PromiseRef::new(&self.system, Timeout::new(timeout)) {
      | Ok(promise_ref) => {
        let timer = self.scheduler.scheduled().last().expect("the timeout is scheduled").0;
        self.made = Some((promise_ref, timer));
      },
      | Err(PromiseRefError::NonPositiveTimeout(_)) => self.refused = true,
      | Err(refusal) => panic!("the scheduler takes the timeout: {refusal}"),
    }
  }

  fn apply(&mut self, action: &str) -> MbtResult {
    match action {
      | "make" => self.make(TIMEOUT),
      | "makeWithoutTime" | "mutantMakeWithoutTime" => self.make(Duration::ZERO),
      | "rest" => {},
      | _ => self.use_address(action)?,
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn use_address(&mut self, action: &str) -> MbtResult {
    let (promise_ref, timer) = self.made.as_ref().ok_or_else(|| io::Error::other("there is no address"))?;
    let (address, no_sender) = (promise_ref.actor_ref(), self.system.dead_letters());
    match action {
      | "send" | "sendLate" | "mutantLateMessageWins" | "mutantTimerOutlivesTheReply" => address.tell(SENT, no_sender),
      | "sendFailure" | "mutantFailureIsAMessage" => {
        address.tell(Status::failure(io::Error::other("failed")), no_sender)
      },
      | "expire" => self.scheduler.advance_until(self.scheduler.deadline(*timer)),
      | "stopAddress" => self.system.stop(address),
      | "completePromise" | "mutantAddressOutlivesThePromise" => {
        promise_ref.promise().try_complete(Ok(Message::new(GIVEN))).map_err(|_| io::Error::other("it is completed"))?;
      },
      | "watch" | "mutantLateWatcherWaits" => self.watcher.tell(Command::Watch(address.clone()), no_sender),
      | "unwatch" => self.watcher.tell(Command::Unwatch(address.clone()), no_sender),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  /// What the promise has come to.
  fn promised(&self, promise_ref: &PromiseRef<Message>) -> Promised {
    let Poll::Ready(result) = pin!(promise_ref.future()).poll(&mut Context::from_waker(Waker::noop())) else {
      return Promised::Open;
    };
    Promised::Completed(match result {
      | Ok(message) => match message.downcast_ref::<&str>() {
        | Some(&SENT) => Ending::Message,
        | Some(&GIVEN) => Ending::Given,
        | other => panic!("nobody has sent {other:?}"),
      },
      | Err(cause) if cause.is::<AskTimeoutError>() => {
        // `PromiseRef.scala:168` names neither the target nor the type, and gives the dead letters as the sender.
        let text = format!(
          "Ask timed out on [unknown] after [5000 ms]. Message of type [unknown] was sent by [{}]. A typical reason for \
           `AskTimeoutException` is that the recipient actor didn't send a reply.",
          self.system.dead_letters()
        );
        assert_eq!(cause.to_string(), text);
        Ending::TimedOut
      },
      | Err(cause) if cause.is::<ActorKilledError>() => Ending::Killed,
      | Err(cause) => {
        assert!(cause.is::<io::Error>(), "the failure of the walk, and not {cause}");
        Ending::Failure
      },
    })
  }

  fn observed(&self) -> Observed {
    let notices = *self.notices.lock().unwrap();
    assert!(notices <= 1, "a watcher is told once, and not {notices} times");
    let (promise, has_name, has_timer) = match &self.made {
      | None => (Promised::NotMade, false, false),
      | Some((promise_ref, timer)) => {
        let address = promise_ref.actor_ref();
        let has_name = self.system.resolve_actor_ref(&address.path()) == *address;
        (self.promised(promise_ref), has_name, self.scheduler.is_pending(*timer))
      },
    };
    let watcher = if notices == 1 { Watched::Told } else { Watched::Unregistered };
    let dead_letters = *self.dead_letters.lock().unwrap();
    Observed { promise, refused: self.refused, has_name, has_timer, watcher, dead_letters }
  }
}

struct PromiseDriver {
  walk: Option<Walk>,
  trail: Rc<RefCell<Trail>>,
}

impl State<PromiseDriver> for Compared<Seen> {
  fn from_driver(driver: &PromiseDriver) -> MbtResult<Self> {
    let walk = driver.walk.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    Ok(Self::observed(Seen { state: walk.observed() }, &driver.trail))
  }
}

impl ReplayDriver for PromiseDriver {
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
    self.walk.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?.apply(action)
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PromiseDriver {
  type State = Compared<Seen>;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`, and returns where the promise leaves them.
fn replay(step: &str, mode: ReplayMode) -> Differences {
  let trail = Rc::new(RefCell::new(Trail::default()));
  let driver = PromiseDriver { walk: None, trail: Rc::clone(&trail) };
  let config = Config {
    test_name: format!("promise_ref {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("promise_ref_contract".to_string()),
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

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// Each broken version differs at its own action, in what it breaks.
fn leaves_every_broken_model(mode: ReplayMode) {
  let left: [(&str, Ways<'_>); 6] = [
    ("FailureIsAMessage", &[&[("promise", "Completed(Message)", "Completed(Failure)")]]),
    ("TimerOutlivesTheReply", &[&[("hasTimer", "true", "false")]]),
    ("LateWatcherWaits", &[&[("told", "false", "true")]]),
    (
      "MakeWithoutTime",
      &[
        &[("hasName", "true", "false"), ("hasTimer", "true", "false"), ("promise", "Open", "NotMade")],
        &[
          ("hasName", "true", "false"),
          ("hasTimer", "true", "false"),
          ("promise", "Open", "NotMade"),
          ("refused", "false", "true"),
        ],
      ],
    ),
    (
      "LateMessageWins",
      &[
        &[("deadLetters", "0", "1"), ("promise", "Completed(Message)", "Completed(Failure)")],
        &[("deadLetters", "0", "1"), ("promise", "Completed(Message)", "Completed(Given)")],
        &[("deadLetters", "0", "1"), ("promise", "Completed(Message)", "Completed(Killed)")],
        &[("deadLetters", "0", "1"), ("promise", "Completed(Message)", "Completed(TimedOut)")],
        &[("deadLetters", "1", "2"), ("promise", "Completed(Message)", "Completed(Failure)")],
        &[("deadLetters", "1", "2"), ("promise", "Completed(Message)", "Completed(Given)")],
        &[("deadLetters", "1", "2"), ("promise", "Completed(Message)", "Completed(Killed)")],
        &[("deadLetters", "1", "2"), ("promise", "Completed(Message)", "Completed(TimedOut)")],
        &[("deadLetters", "2", "3"), ("promise", "Completed(Message)", "Completed(Failure)")],
        &[("deadLetters", "2", "3"), ("promise", "Completed(Message)", "Completed(Given)")],
        &[("deadLetters", "2", "3"), ("promise", "Completed(Message)", "Completed(Killed)")],
        &[("deadLetters", "2", "3"), ("promise", "Completed(Message)", "Completed(TimedOut)")],
      ],
    ),
    (
      "AddressOutlivesThePromise",
      &[&[("hasName", "true", "false"), ("hasTimer", "true", "false"), ("told", "false", "true")]],
    ),
  ];
  for (mutant, found) in left {
    let differences = replay(&format!("mutantStep{mutant}"), mode);
    let expected: Differences =
      found.iter().flat_map(|found| differences_after(&format!("mutant{mutant}"), found)).collect();
    assert_eq!(differences, expected, "{mutant}");
  }
}

#[test]
fn a_promise_ref_does_as_in_the_cached_walks() {
  follows_the_model(ReplayMode::Cache);
}

#[test]
fn a_promise_ref_leaves_every_cached_broken_walk() {
  leaves_every_broken_model(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/promise-ref.json"]
fn a_promise_ref_does_as_in_the_model() {
  follows_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via mbt-replays/promise-ref-mutants.json"]
fn a_promise_ref_leaves_every_broken_model() {
  leaves_every_broken_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
