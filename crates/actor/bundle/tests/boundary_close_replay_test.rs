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

// Replays the traces of `specs/interface/boundary_close_contract.qnt` (#635) against a system
// whose shard boundary's `close` panics or returns. Pekko v2.0.0 closes its
// scheduler from a termination callback that runs once
// (`ActorSystem.scala:1093`); the callbacks are chained with `andThen`
// (`ActorSystem.scala:1354`), so one that throws is logged, `whenTerminated`
// still completes and `terminate` does not throw. Each step applies the
// trace's input and compares what the system shows with the state the spec
// reached: the close attempts, whether the caller saw the panic, the end, the
// callback runs, the logged errors, and which payloads the boundary keeps.

use core::time::Duration;

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem};
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::supervision::FailureCatcher;
use serde::Deserialize;

use std::any::Any;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  input: String,
  catches: bool,
  close_fails: bool,
  close_attempts: Vec<String>,
  caller_unwound: bool,
  completed: bool,
  callback_runs: Vec<String>,
  errors: Vec<String>,
  held: Vec<String>,
  released: Vec<String>,
}

// Written by scripts/boundary_close_traces.py.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  close_returns_test: Vec<Step>,
  caught_failure_test: Vec<Step>,
  uncaught_failure_test: Vec<Step>,
  dropped_uncaught_failure_test: Vec<Step>,
  dropped_caught_failure_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("boundary_close_traces.json")).expect("decode the boundary close traces")
}

struct CloseFailingBoundary {
  transport: ChannelBoundary,
  attempts: AtomicUsize,
  fails: bool,
  catches: bool,
  // While set, the boundary hands nothing out until its `close` has been
  // tried, as a transport with an envelope still in flight would: the
  // system's own drives during the end then leave the envelope where it is.
  hold_until_close: AtomicBool,
}

impl ShardBoundary for CloseFailingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    if self.catches {
      self.transport.failure_catcher()
    } else {
      None
    }
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    if self.holding() {
      return None;
    }
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    if self.holding() {
      return None;
    }
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    !self.holding() && self.transport.has_pending()
  }

  fn close(&self) {
    self.attempts.fetch_add(1, Ordering::SeqCst);
    assert!(!self.fails, "the boundary's close is interrupted");
    self.transport.close();
  }
}

#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<String>>,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error
      && event.message().is_some_and(|text| text.contains("the shard boundary failed to close"))
    {
      self
        .errors
        .lock()
        .expect("the sink lock is not poisoned")
        .push(event.message().expect("the event carries a message").to_string());
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

// A payload that counts how many times it has been dropped.
struct Released(Arc<AtomicUsize>);

impl Drop for Released {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

struct World {
  boundary: Arc<CloseFailingBoundary>,
  system: Option<ActorSystem>,
  ended: TerminationFuture,
  without_mailbox: ActorRef,
  sender: ActorRef,
  sink: Arc<ErrorSink>,
  callback_runs: Arc<AtomicUsize>,
  payloads: BTreeMap<String, Arc<AtomicUsize>>,
  unwound: bool,
}

impl World {
  fn new(catches: bool, fails: bool) -> Self {
    let boundary = Arc::new(CloseFailingBoundary {
      transport: ChannelBoundary::new(),
      attempts: AtomicUsize::new(0),
      fails,
      catches,
      hold_until_close: AtomicBool::new(false),
    });
    let mut system = ActorSystem::new("BoundaryCloseReplay", boundary.clone());
    let sink = Arc::new(ErrorSink::default());
    system.set_event_sink(sink.clone());
    // The user guardian of a system driven by hand has no mailbox, so what it
    // is sent goes through the boundary.
    let without_mailbox = system.guardian();
    let sender = system.dead_letters();
    // From here on, what the trace sends stays in flight in the boundary
    // until the end tries its close, so the end's own drives leave it.
    system.run_until_idle();
    boundary.hold_until_close.store(true, Ordering::SeqCst);
    let ended = system.when_terminated();
    Self {
      boundary,
      system: Some(system),
      ended,
      without_mailbox,
      sender,
      sink,
      callback_runs: Arc::new(AtomicUsize::new(0)),
      payloads: BTreeMap::new(),
      unwound: false,
    }
  }

  fn system(&mut self) -> &mut ActorSystem {
    self.system.as_mut().expect("the system is not dropped")
  }

  fn send(&mut self, name: &str) {
    let count = Arc::new(AtomicUsize::new(0));
    self.payloads.insert(name.to_string(), Arc::clone(&count));
    self.without_mailbox.tell(Released(count), self.sender.clone());
  }

  fn apply(&mut self, input: &str) {
    match input {
      | "register_callback" => {
        let counter = Arc::clone(&self.callback_runs);
        self
          .system()
          .register_on_termination(move || {
            counter.fetch_add(1, Ordering::SeqCst);
          })
          .expect("a running system accepts a termination callback");
      },
      | "send_before" => self.send("pre"),
      | "send_after" => self.send("post"),
      | "terminate" => {
        let system = self.system();
        let unwound = catch_unwind(AssertUnwindSafe(|| {
          system.terminate_and_run();
        }))
        .is_err();
        self.unwound = unwound;
      },
      | "drive" => {
        // Each drive of a terminated system takes one envelope from the
        // boundary and drops it; drive until the boundary holds nothing.
        for _ in 0..64 {
          let system = self.system();
          catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect("a drive after the end does not unwind");
          if !self.boundary.has_pending() {
            break;
          }
        }
        self.unwound = false;
      },
      | "drop" => {
        let system = self.system.take().expect("the system is dropped once");
        let unwound = catch_unwind(AssertUnwindSafe(move || drop(system))).is_err();
        self.unwound = unwound;
      },
      | _ => panic!("unknown boundary close input {input}"),
    }
  }

  fn check(&self, step: &Step) {
    let input = step.input.as_str();
    assert_eq!(self.boundary.attempts(), step.close_attempts.len(), "{input}: close attempts");
    if matches!(input, "terminate" | "drop") {
      assert_eq!(self.unwound, step.caller_unwound, "{input}: the panic reached the caller");
    }
    assert_eq!(self.ended.is_completed(), step.completed, "{input}: the end completed");
    assert_eq!(self.callback_runs.load(Ordering::SeqCst), step.callback_runs.len(), "{input}: callback runs");
    let errors = self.sink.errors.lock().expect("the sink lock is not poisoned").len();
    assert_eq!(errors, step.errors.len(), "{input}: close failures logged");
    // Once the system is dropped, what its boundary still keeps is the
    // boundary's own business; before that, the spec says what it keeps.
    if input != "drop" {
      for name in &step.held {
        assert_eq!(self.released(name), 0, "{input}: the boundary keeps {name}");
      }
    }
    for name in &step.released {
      assert_eq!(self.released(name), 1, "{input}: {name} is released once");
    }
  }

  fn released(&self, name: &str) -> usize {
    self.payloads.get(name).unwrap_or_else(|| panic!("{name} was sent")).load(Ordering::SeqCst)
  }
}

impl CloseFailingBoundary {
  fn attempts(&self) -> usize {
    self.attempts.load(Ordering::SeqCst)
  }

  fn holding(&self) -> bool {
    self.hold_until_close.load(Ordering::SeqCst) && self.attempts() == 0
  }
}

fn replay(steps: Vec<Step>, expected_inputs: &[&str]) {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);

  let mut world: Option<World> = None;
  for step in &steps {
    match step.input.as_str() {
      | "ready" => {},
      | "configure" => world = Some(World::new(step.catches, step.close_fails)),
      | input => {
        let world = world.as_mut().expect("the trace configures the system first");
        world.apply(input);
        world.check(step);
      },
    }
  }
}

#[test]
fn boundary_close_replay_close_returns() {
  replay(
    traces().close_returns_test,
    &["ready", "configure", "register_callback", "send_before", "terminate", "send_after", "drop"],
  );
}

#[test]
fn boundary_close_replay_caught_failure() {
  replay(
    traces().caught_failure_test,
    &["ready", "configure", "register_callback", "send_before", "terminate", "send_after", "drop"],
  );
}

#[test]
fn boundary_close_replay_uncaught_failure() {
  replay(
    traces().uncaught_failure_test,
    &["ready", "configure", "register_callback", "send_before", "terminate", "drive", "send_after", "drop"],
  );
}

#[test]
fn boundary_close_replay_dropped_uncaught_failure() {
  replay(traces().dropped_uncaught_failure_test, &["ready", "configure", "send_before", "drop"]);
}

#[test]
fn boundary_close_replay_dropped_caught_failure() {
  replay(traces().dropped_caught_failure_test, &["ready", "configure", "register_callback", "drop"]);
}

// The runs of a mutant, written by scripts/boundary_close_traces.py; a mutant
// names only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MutantTraces {
  #[serde(default)]
  close_returns_test: Vec<Step>,
  #[serde(default)]
  caught_failure_test: Vec<Step>,
}

/// Replays a mutant's run and returns the message of the check that rejected
/// it. Every mutant here differs at `terminate`, after the close was tried, so
/// the system that the panic drops does not try it again.
fn rejection(steps: Vec<Step>, expected_inputs: &[&str]) -> String {
  assert!(!steps.is_empty(), "the mutant's fixture has the run");
  let error = catch_unwind(AssertUnwindSafe(|| replay(steps, expected_inputs)))
    .expect_err("the real system replays the mutant's run");
  error.downcast_ref::<String>().cloned().unwrap_or_default()
}

fn mutant(fixture: &str) -> MutantTraces {
  itf::from_str(fixture).expect("decode the mutant's traces")
}

// Negative controls (#854): each mutant breaks one rule of the spec, and the
// real system rejects its run at the check of that rule.
#[test]
fn boundary_close_replay_rejects_a_catcher_that_lets_the_panic_through() {
  let steps = mutant(include_str!("boundary_close_catcher_unwinds_traces.json")).caught_failure_test;
  let message =
    rejection(steps, &["ready", "configure", "register_callback", "send_before", "terminate", "send_after", "drop"]);
  assert!(message.contains("terminate: the panic reached the caller"), "{message}");
}

#[test]
fn boundary_close_replay_rejects_a_caught_failure_that_is_not_logged() {
  let steps = mutant(include_str!("boundary_close_failure_unlogged_traces.json")).caught_failure_test;
  let message =
    rejection(steps, &["ready", "configure", "register_callback", "send_before", "terminate", "send_after", "drop"]);
  assert!(message.contains("terminate: close failures logged"), "{message}");
}

#[test]
fn boundary_close_replay_rejects_an_end_that_skips_its_callback() {
  let steps = mutant(include_str!("boundary_close_callback_skipped_traces.json")).close_returns_test;
  let message =
    rejection(steps, &["ready", "configure", "register_callback", "send_before", "terminate", "send_after", "drop"]);
  assert!(message.contains("terminate: callback runs"), "{message}");
}
