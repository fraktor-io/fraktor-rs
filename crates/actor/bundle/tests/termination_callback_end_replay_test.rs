// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// #707, #836: replays the runs of `specs/interface/termination_callback_end_contract.qnt`
// against a real system. The fixture `termination_callback_end_traces.json`
// holds the states of every run but the ones that show a defect;
// `scripts/termination_callback_end_traces.py` regenerates it.
//
// The callback of `first` plays the inputs the model takes while it runs
// (stopping `second`, stopping `/user`, driving the system, calling
// `terminate`) and checks the state after each one, so the state while the
// callback is still on the stack is compared too. `return` and `drive` are
// checked outside it. The system is shared behind a lock so the callback can
// call `terminate`; the replay drives it outside through a weak handle,
// without holding the lock.
//
// Each comparison keeps the first step at which the system differs from the
// model. The negative control replays the spec's two defect runs, where the
// end completes inside the callback: the nested drive of #707
// (`bugEndsInsideTheCallbackTest`) and `terminate` of #836
// (`bugTerminateEndsInsideTheCallbackTest`). The system must differ from each
// at that step, in whether the end has completed.
//
// #578: the replay also drives `registerOnTermination`. A `register` input
// registers the callback the model's `registered` ends with; `cbFail` panics
// when the end runs it. After each step the replay compares the callbacks
// that ran, the `Error` reports the dispatcher published for them, and
// whether the call that drove the step returned. The negative control
// replays the defects that drop the report or raise what the callback threw;
// the system differs from each at the drive that runs the callbacks, the
// first step after `register` where a report can happen.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
/// The log source of Pekko's default dispatcher, whose `reportFailure`
/// publishes what a termination callback threw (`AbstractDispatcher.scala:220-224`).
const DISPATCHER_LOG_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";

/// The `registerOnTermination` callback that panics when it runs.
const FAILING_CALLBACK: &str = "cbFail";

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  input: String,
  notified: Vec<String>,
  completed: bool,
  wakes: Vec<String>,
  registered: Vec<String>,
  ran_callbacks: Vec<String>,
  reports: i64,
  escaped: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  end_from_a_callback_test: Vec<Step>,
  end_from_a_callback_without_a_sibling_test: Vec<Step>,
  end_on_the_next_drive_test: Vec<Step>,
  no_end_test: Vec<Step>,
  terminate_from_a_callback_test: Vec<Step>,
  terminate_from_a_callback_without_a_sibling_test: Vec<Step>,
  terminate_then_go_on_test: Vec<Step>,
  register_on_termination_failure_reported_test: Vec<Step>,
  bug_ends_inside_the_callback_test: Vec<Step>,
  bug_terminate_ends_inside_the_callback_test: Vec<Step>,
  bug_register_on_termination_failure_unreported_test: Vec<Step>,
  bug_register_on_termination_failure_rethrown_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("termination_callback_end_traces.json"))
    .expect("decode the termination callback end traces")
}

/// The ordinary top-level actor that is still running when `/user` stops.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Counts the `Error` events the dispatcher publishes for the failing callback.
#[derive(Default)]
struct CallbackFailureReports(Mutex<usize>);

impl EventSink for CallbackFailureReports {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error
      && event.log_source() == DISPATCHER_LOG_SOURCE
      && event.message() == Some(FAILING_CALLBACK)
    {
      *self.0.lock().expect("the report count") += 1;
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

#[derive(Default)]
struct WakeCount(Mutex<usize>);

impl Wake for WakeCount {
  fn wake(self: Arc<Self>) {
    *self.0.lock().expect("the wake count") += 1;
  }
}

/// What the replay compares with the model, in the model's terms.
#[derive(Clone, Debug, PartialEq, Eq)]
struct State {
  notified: Vec<String>,
  completed: bool,
  wakes: usize,
  ran_callbacks: Vec<String>,
  reports: usize,
  escaped: bool,
}

impl From<&Step> for State {
  fn from(step: &Step) -> Self {
    Self {
      notified: step.notified.clone(),
      completed: step.completed,
      wakes: step.wakes.len(),
      ran_callbacks: step.ran_callbacks.clone(),
      reports: usize::try_from(step.reports).expect("a report count"),
      escaped: step.escaped,
    }
  }
}

/// The first step after which the system differs from the model.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  input: String,
  model: State,
  system: State,
}

/// What the replay compares with the model: the callbacks that ran, the end
/// future, and how often it woke its waiter.
#[derive(Clone)]
struct Observed {
  notified: Arc<Mutex<Vec<String>>>,
  future: TerminationFuture,
  wakes: Arc<WakeCount>,
  ran_callbacks: Arc<Mutex<Vec<String>>>,
  reports: Arc<CallbackFailureReports>,
  escaped: Arc<Mutex<bool>>,
  divergence: Arc<Mutex<Option<Divergence>>>,
}

impl Observed {
  fn state(&self) -> State {
    State {
      notified: self.notified.lock().expect("the notified list").clone(),
      completed: self.future.is_completed(),
      wakes: *self.wakes.0.lock().expect("the wake count"),
      ran_callbacks: self.ran_callbacks.lock().expect("the callbacks that ran").clone(),
      reports: *self.reports.0.lock().expect("the report count"),
      escaped: *self.escaped.lock().expect("the escape flag"),
    }
  }

  /// Registers the `registerOnTermination` callback `step` adds: the last one
  /// the model's `registered` names.
  fn register(&self, weak: &WeakActorSystem, step: &Step) {
    let name = step.registered.last().expect("a registered callback").clone();
    let ran = Arc::clone(&self.ran_callbacks);
    weak
      .register_on_termination(move || {
        ran.lock().expect("the callbacks that ran").push(name.clone());
        assert!(name != FAILING_CALLBACK, "{FAILING_CALLBACK}");
      })
      .expect("a registration before the end");
  }

  /// Runs `drive`, and records whether it unwound instead of returning.
  fn drive(&self, drive: impl FnOnce()) {
    if panic::catch_unwind(AssertUnwindSafe(drive)).is_err() {
      *self.escaped.lock().expect("the escape flag") = true;
    }
  }

  /// Compares the state after `step` with the model's, and keeps the first
  /// difference.
  fn check(&self, step: &Step) {
    let (model, system) = (State::from(step), self.state());
    let mut divergence = self.divergence.lock().expect("the divergence");
    if model != system && divergence.is_none() {
      *divergence = Some(Divergence { input: step.input.clone(), model, system });
    }
  }
}

/// Takes the next input when it happens inside the callback, and leaves
/// `return` and `drive` to the replay outside.
fn next_inside_the_callback(script: &Mutex<VecDeque<Step>>) -> Option<Step> {
  let mut script = script.lock().expect("the script");
  let inside =
    script.front().is_some_and(|next| next.input != "return" && next.input != "drive" && next.input != "register");
  if inside {
    script.pop_front()
  } else {
    None
  }
}

fn next_step(script: &Mutex<VecDeque<Step>>) -> Option<Step> {
  script.lock().expect("the script").pop_front()
}

struct World {
  shared: Arc<Mutex<Option<ActorSystem>>>,
  weak: WeakActorSystem,
  first: ActorRef,
  script: Arc<Mutex<VecDeque<Step>>>,
  observed: Observed,
}

impl World {
  fn new() -> Self {
    let shared: Arc<Mutex<Option<ActorSystem>>> =
      Arc::new(Mutex::new(Some(ActorSystem::new("TerminationCallbackEndReplay", Arc::new(ChannelBoundary::new())))));
    let reports = Arc::new(CallbackFailureReports::default());
    let (weak, worker, first, second, future) = {
      let mut guard = shared.lock().expect("the shared system");
      let system = guard.as_mut().expect("the shared system");
      system.set_event_sink(Arc::clone(&reports) as Arc<dyn EventSink>);
      let worker = system.actor_of(Props::new(|| Idle));
      let first = system.function_ref("first", |_: Option<&ActorRef>, _: Message| {});
      let second = system.function_ref("second", |_: Option<&ActorRef>, _: Message| {});
      (system.downgrade(), worker, first, second, system.when_terminated())
    };
    weak.run_until_idle();
    let user_guardian = weak.resolve_actor_ref(&worker.path().parent());

    let wakes = Arc::new(WakeCount::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut polled = future.clone();
    assert!(matches!(Pin::new(&mut polled).poll(&mut Context::from_waker(&waker)), Poll::Pending));
    let observed = Observed {
      notified: Arc::new(Mutex::new(Vec::new())),
      future,
      wakes,
      ran_callbacks: Arc::new(Mutex::new(Vec::new())),
      reports,
      escaped: Arc::new(Mutex::new(false)),
      divergence: Arc::new(Mutex::new(None)),
    };

    let script = Arc::new(Mutex::new(VecDeque::new()));
    weak.on_termination({
      let (first, observed, script) = (first.clone(), observed.clone(), Arc::clone(&script));
      let (weak, shared) = (weak.clone(), Arc::clone(&shared));
      move |stopped: &ActorRef| {
        if stopped == &second {
          observed.notified.lock().expect("the notified list").push("second".to_string());
          return;
        }
        if stopped != &first {
          return;
        }
        observed.notified.lock().expect("the notified list").push("first".to_string());
        // Play the inputs the model takes while this callback runs, up to
        // its return.
        while let Some(step) = next_inside_the_callback(&script) {
          match step.input.as_str() {
            | "stop_first" => {},
            | "stop_second" => weak.stop(&second),
            | "stop_user" => weak.stop(&user_guardian),
            | "run" => weak.run_until_idle(),
            | "terminate" => {
              shared.lock().expect("the shared system").as_mut().expect("the shared system").terminate();
            },
            | other => panic!("unexpected input inside the callback: {other}"),
          }
          observed.check(&step);
        }
      }
    });
    Self { shared, weak, first, script, observed }
  }
}

impl Drop for World {
  /// Takes the system out of the lock and drops it outside, which also
  /// breaks the cycle through the callback that holds the lock.
  fn drop(&mut self) {
    let system = self.shared.lock().ok().and_then(|mut guard| guard.take());
    drop(system);
  }
}

/// Replays `steps` and returns the first step at which the system differs
/// from the model.
fn first_divergence(steps: Vec<Step>, expected_inputs: &[&str]) -> Option<Divergence> {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);
  let (ready, rest) = steps.split_first().expect("a run starts with its initial state");
  assert_eq!(ready.input, "ready");

  let world = World::new();
  world.observed.check(ready);
  world.script.lock().expect("the script").extend(rest.iter().cloned());
  while let Some(step) = next_step(&world.script) {
    match step.input.as_str() {
      | "stop_first" => {
        world.script.lock().expect("the script").push_front(step);
        world.weak.stop(&world.first);
      },
      | "return" => world.observed.check(&step),
      | "register" => {
        world.observed.register(&world.weak, &step);
        world.observed.check(&step);
      },
      | "drive" => {
        world.observed.drive(|| world.weak.run_until_idle());
        world.observed.check(&step);
      },
      | other => panic!("unexpected input outside the callback: {other}"),
    }
  }
  let divergence = world.observed.divergence.lock().expect("the divergence").take();
  drop(world);
  divergence
}

fn replay(steps: Vec<Step>, expected_inputs: &[&str]) {
  assert_eq!(first_divergence(steps, expected_inputs), None);
}

#[test]
fn termination_callback_end_replay_end_from_a_callback() {
  replay(
    traces().end_from_a_callback_test,
    &["ready", "stop_first", "stop_second", "stop_user", "run", "return", "drive"],
  );
}

#[test]
fn termination_callback_end_replay_end_from_a_callback_without_a_sibling() {
  replay(
    traces().end_from_a_callback_without_a_sibling_test,
    &["ready", "stop_first", "stop_user", "run", "return", "drive"],
  );
}

#[test]
fn termination_callback_end_replay_end_on_the_next_drive() {
  replay(traces().end_on_the_next_drive_test, &["ready", "stop_first", "stop_second", "stop_user", "return", "drive"]);
}

#[test]
fn termination_callback_end_replay_no_end() {
  replay(traces().no_end_test, &["ready", "stop_first", "stop_second", "return"]);
}

#[test]
fn termination_callback_end_replay_terminate_from_a_callback() {
  replay(
    traces().terminate_from_a_callback_test,
    &["ready", "stop_first", "stop_second", "terminate", "return", "drive"],
  );
}

#[test]
fn termination_callback_end_replay_terminate_from_a_callback_without_a_sibling() {
  replay(
    traces().terminate_from_a_callback_without_a_sibling_test,
    &["ready", "stop_first", "terminate", "return", "drive"],
  );
}

#[test]
fn termination_callback_end_replay_terminate_then_go_on() {
  replay(
    traces().terminate_then_go_on_test,
    &["ready", "stop_first", "terminate", "stop_second", "run", "return", "drive"],
  );
}

// #578: a `registerOnTermination` callback that panics is reported once, the
// one registered before it still runs, and the drive that ends the system
// returns.
#[test]
fn termination_callback_end_replay_register_on_termination_failure_reported() {
  replay(
    traces().register_on_termination_failure_reported_test,
    &["ready", "register", "register", "stop_first", "terminate", "return", "drive"],
  );
}

// #578, negative control: the system differs from each defect at the drive
// that runs `cbFail`, in the report count or in whether the drive returned.
#[test]
fn termination_callback_end_replay_rejects_each_unreported_or_rethrown_failure() {
  let traces = traces();
  let inputs = &["ready", "register", "stop_first", "terminate", "return", "drive"][..];
  let unreported =
    first_divergence(traces.bug_register_on_termination_failure_unreported_test, inputs).expect("the system reports");
  assert_eq!(unreported.input, "drive", "{unreported:?}");
  assert!(unreported.model.reports == 0 && unreported.system.reports == 1, "{unreported:?}");
  let rethrown =
    first_divergence(traces.bug_register_on_termination_failure_rethrown_test, inputs).expect("the system returns");
  assert_eq!(rethrown.input, "drive", "{rethrown:?}");
  assert!(rethrown.model.escaped && !rethrown.system.escaped, "{rethrown:?}");
  assert_eq!(rethrown.model.reports, rethrown.system.reports, "{rethrown:?}");
}

#[test]
fn termination_callback_end_replay_rejects_each_end_inside_the_callback() {
  let traces = traces();
  for (run, steps, inputs, at) in [
    (
      "bugEndsInsideTheCallbackTest",
      traces.bug_ends_inside_the_callback_test,
      &["ready", "stop_first", "stop_second", "stop_user", "run"][..],
      "run",
    ),
    (
      "bugTerminateEndsInsideTheCallbackTest",
      traces.bug_terminate_ends_inside_the_callback_test,
      &["ready", "stop_first", "stop_second", "terminate"][..],
      "terminate",
    ),
  ] {
    let divergence = first_divergence(steps, inputs).unwrap_or_else(|| panic!("{run}: the system follows the defect"));
    assert_eq!(divergence.input, at, "{run}: the system differs from the defect at another step");
    assert!(divergence.model.completed && !divergence.system.completed, "{run}: {divergence:?}");
  }
}
