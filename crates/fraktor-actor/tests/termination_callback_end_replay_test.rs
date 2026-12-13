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

// #707, #836: replays the runs of `specs/termination_callback_end.qnt`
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

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, TerminationFuture, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Deserialize)]
struct Step {
  input: String,
  notified: Vec<String>,
  completed: bool,
  wakes: Vec<String>,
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
  bug_ends_inside_the_callback_test: Vec<Step>,
  bug_terminate_ends_inside_the_callback_test: Vec<Step>,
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
}

impl From<&Step> for State {
  fn from(step: &Step) -> Self {
    Self { notified: step.notified.clone(), completed: step.completed, wakes: step.wakes.len() }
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
  divergence: Arc<Mutex<Option<Divergence>>>,
}

impl Observed {
  fn state(&self) -> State {
    State {
      notified: self.notified.lock().expect("the notified list").clone(),
      completed: self.future.is_completed(),
      wakes: *self.wakes.0.lock().expect("the wake count"),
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
  let inside = script.front().is_some_and(|next| next.input != "return" && next.input != "drive");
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
    let (weak, worker, first, second, future) = {
      let mut guard = shared.lock().expect("the shared system");
      let system = guard.as_mut().expect("the shared system");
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
    let observed =
      Observed { notified: Arc::new(Mutex::new(Vec::new())), future, wakes, divergence: Arc::new(Mutex::new(None)) };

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
      | "drive" => {
        world.weak.run_until_idle();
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
