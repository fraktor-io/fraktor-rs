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

//! #384 regression tests for `TestActorRef` termination checks without
//! borrowing `Executor` (Pekko `dungeon/Dispatch.scala:71`,
//! `ActorRef.scala:361`, `TestActorRef.scala:126`).
//!
//! Scenarios R1-R7 cover re-entrant calls from another actor's `receive`,
//! concurrent calls from another thread while `Executor` is borrowed,
//! normal stop, `system.terminate()`, restart, `pre_start` failure, and
//! live probe-backed accessors, which run on the same thread and are
//! refused from another thread until stage 5 (#688, #256).

use core::any::Any;
use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use core::any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
use std::thread;
const SPEC_SYSTEM_NAME: &str = "TestActorRefLockFreeTest";
const UNDERLYING_TERMINATED: &str = "underlying actor is terminated";

type TerminatedLog = Arc<Mutex<Vec<Result<bool, String>>>>;
type PanicLog = Arc<Mutex<Vec<Option<String>>>>;

fn panic_text(payload: Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (*text).to_string();
  }
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  String::from("<non-string panic>")
}

fn catch_panic_text(call: impl FnOnce()) -> Option<String> {
  catch_unwind(AssertUnwindSafe(call)).err().map(panic_text)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct SnapshotActor {
  counter: i64,
  post_restart_called: bool,
}

impl Actor for SnapshotActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "expected");
    if let Some(value) = message.downcast_ref::<i64>() {
      self.counter += value;
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restart_called = true;
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.clone()))
  }
}

struct FailingPreStartActor;

impl Actor for FailingPreStartActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    panic!("pre_start failure");
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct TerminatedObserver {
  target: Arc<TestActorRef>,
  concurrent: bool,
  observed: TerminatedLog,
}

impl Actor for TerminatedObserver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let check = || catch_unwind(AssertUnwindSafe(|| self.target.is_terminated())).map_err(panic_text);
    let result = if self.concurrent { thread::scope(|scope| scope.spawn(check).join().unwrap()) } else { check() };
    self.observed.lock().unwrap().push(result);
    Ok(())
  }
}

#[derive(Clone, Copy)]
enum ProbeAccessor {
  UnderlyingSnapshot,
  ReceiveTimeout,
}

struct ProbeAccessorObserver {
  target: Arc<TestActorRef>,
  accessor: ProbeAccessor,
  concurrent: bool,
  observed: PanicLog,
}

impl Actor for ProbeAccessorObserver {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let call = || match self.accessor {
      | ProbeAccessor::UnderlyingSnapshot => catch_panic_text(|| {
        let _ = self.target.underlying_snapshot::<SnapshotActor>();
      }),
      | ProbeAccessor::ReceiveTimeout => catch_panic_text(|| {
        let _ = self.target.receive_timeout();
      }),
    };
    let result = if self.concurrent { thread::scope(|scope| scope.spawn(call).join().unwrap()) } else { call() };
    self.observed.lock().unwrap().push(result);
    Ok(())
  }
}

fn observe_is_terminated(spec: &mut FraktorSpec, target: &Arc<TestActorRef>, concurrent: bool) -> Result<bool, String> {
  let observed = TerminatedLog::default();
  let log = observed.clone();
  let target = target.clone();
  let observer = spec.system_mut().actor_of(Props::new(move || TerminatedObserver {
    target: target.clone(),
    concurrent,
    observed: log.clone(),
  }));
  observer.tell("check", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  let results = observed.lock().unwrap();
  assert_eq!(results.len(), 1, "observer should record exactly one result");
  results[0].clone()
}

fn observe_probe_accessor(
  spec: &mut FraktorSpec,
  target: &Arc<TestActorRef>,
  accessor: ProbeAccessor,
  concurrent: bool,
) -> Option<String> {
  let observed = PanicLog::default();
  let log = observed.clone();
  let target = target.clone();
  let observer = spec.system_mut().actor_of(Props::new(move || ProbeAccessorObserver {
    target: target.clone(),
    accessor,
    concurrent,
    observed: log.clone(),
  }));
  observer.tell("check", spec.system().dead_letters());
  spec.system_mut().run_until_idle();
  let results = observed.lock().unwrap();
  assert_eq!(results.len(), 1, "observer should record exactly one result");
  results[0].clone()
}

// R1: live TestActorRef::is_terminated() from another actor's receive returns false.
#[test]
fn r1_live_is_terminated_from_another_actor_receive_returns_false() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = Arc::new(TestActorRef::new(spec.system_mut(), SnapshotActor::default));

  let result = observe_is_terminated(&mut spec, &target, false);
  assert_eq!(result, Ok(false));

  spec.terminate();
}

// R2: live TestActorRef::is_terminated() from another thread while receive borrows Executor returns false.
#[test]
fn r2_live_is_terminated_from_concurrent_thread_during_receive_returns_false() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = Arc::new(TestActorRef::new(spec.system_mut(), SnapshotActor::default));

  let result = observe_is_terminated(&mut spec, &target, true);
  assert_eq!(result, Ok(false));

  spec.terminate();
}

// R3: stopped TestActorRef::is_terminated() from another actor's receive and a concurrent thread returns true.
#[test]
fn r3_stopped_is_terminated_from_receive_and_concurrent_thread_returns_true() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = Arc::new(TestActorRef::new(spec.system_mut(), SnapshotActor::default));

  spec.system_mut().stop(&target.actor_ref());
  spec.system_mut().run_until_idle();

  assert_eq!(observe_is_terminated(&mut spec, &target, false), Ok(true));
  assert_eq!(observe_is_terminated(&mut spec, &target, true), Ok(true));

  spec.terminate();
}

// R4: stopped TestActorRef (normal stop and system.terminate()) reports terminated on
// is_terminated(), underlying_snapshot(), and receive_timeout() without borrowing Executor.
#[test]
fn r4_stopped_and_system_terminated_accessors_report_terminated() {
  // Normal stop: re-entrant and concurrent accessors.
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let stopped = Arc::new(TestActorRef::new(spec.system_mut(), SnapshotActor::default));
  spec.system_mut().stop(&stopped.actor_ref());
  spec.system_mut().run_until_idle();

  for concurrent in [false, true] {
    assert_eq!(observe_is_terminated(&mut spec, &stopped, concurrent), Ok(true));
    assert_eq!(
      observe_probe_accessor(&mut spec, &stopped, ProbeAccessor::UnderlyingSnapshot, concurrent),
      Some(UNDERLYING_TERMINATED.to_string()),
    );
    assert_eq!(
      observe_probe_accessor(&mut spec, &stopped, ProbeAccessor::ReceiveTimeout, concurrent),
      Some(UNDERLYING_TERMINATED.to_string()),
    );
  }
  spec.terminate();

  // system.terminate(): stop_all closes mailboxes without calling handle.mark_terminated().
  let mut terminated_spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let after_system_terminate = TestActorRef::new(terminated_spec.system_mut(), SnapshotActor::default);
  terminated_spec.terminate();

  assert!(after_system_terminate.is_terminated());
  assert_eq!(
    catch_panic_text(|| {
      let _ = after_system_terminate.underlying_snapshot::<SnapshotActor>();
    }),
    Some(UNDERLYING_TERMINATED.to_string()),
  );
  assert_eq!(
    catch_panic_text(|| {
      let _ = after_system_terminate.receive_timeout();
    }),
    Some(UNDERLYING_TERMINATED.to_string()),
  );
}

// R5: restarted live TestActorRef::is_terminated() from receive and a concurrent thread returns false.
#[test]
fn r5_restarted_live_is_terminated_from_receive_and_concurrent_thread_returns_false() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = spec.test_actor();
  let target = Arc::new(TestActorRef::new(spec.system_mut(), SnapshotActor::default));
  let failure = EventFilter::typed(any::type_name::<&str>()).with_message("expected").with_occurrences(1);

  failure.intercept(spec.system_mut(), || target.tell("boom", sender.clone()));
  let snapshot = target.underlying_snapshot::<SnapshotActor>();
  assert!(snapshot.post_restart_called, "actor should have completed restart");

  assert_eq!(observe_is_terminated(&mut spec, &target, false), Ok(false));
  assert_eq!(observe_is_terminated(&mut spec, &target, true), Ok(false));

  spec.terminate();
}

// R6: pre_start failure still panics in wait_for_start with the expected message.
#[test]
fn r6_pre_start_failure_panics_via_wait_for_start() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let panic = catch_panic_text(|| {
    let _ = TestActorRef::new(spec.system_mut(), || FailingPreStartActor);
  });
  let message = panic.expect("pre_start failure must panic in TestActorRef::new");
  assert!(
    message.starts_with("the actor at ") && message.ends_with(" failed to start"),
    "unexpected panic message: {message}",
  );
  spec.terminate();
}

// R7 (#688, #1224): live underlying_snapshot() and receive_timeout() called
// from another actor's receive or from another thread return without
// `already borrowed`.
#[test]
fn r7_live_probe_accessors_during_receive_return_on_same_and_another_thread() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = Arc::new(TestActorRef::new(spec.system_mut(), SnapshotActor::default));

  for accessor in [ProbeAccessor::UnderlyingSnapshot, ProbeAccessor::ReceiveTimeout] {
    assert_eq!(observe_probe_accessor(&mut spec, &target, accessor, false), None);
    assert_eq!(observe_probe_accessor(&mut spec, &target, accessor, true), None);
  }

  spec.terminate();
}

struct ReceivesDirectlyIntoSelf;

impl Actor for ReceivesDirectlyIntoSelf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(target) = message.downcast_ref::<Arc<TestActorRef>>() {
      target.receive("inner");
    };
    Ok(())
  }
}

#[test]
fn direct_receive_from_own_receive_handler_panics() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let target = Arc::new(TestActorRef::new(spec.system_mut(), || ReceivesDirectlyIntoSelf));

  let panic = catch_panic_text(|| target.receive(Arc::clone(&target)));

  assert_eq!(panic.as_deref(), Some("cannot receive directly while the actor cell is outside its mailbox"));
  spec.terminate();
}

/// Records each message, and holds the run of `"hold"` until the test lets it go.
struct HoldsItsRun {
  handled: Arc<Mutex<Vec<&'static str>>>,
  entered: Sender<()>,
  release: Arc<Mutex<Receiver<()>>>,
}

impl Actor for HoldsItsRun {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text = *message.downcast_ref::<&'static str>().expect("the test sends text");
    if text == "hold" {
      self.entered.send(()).expect("the test waits for the run");
      let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
      self.release.lock().unwrap().recv_timeout(limit).expect("the test lets the run go");
    }
    self.handled.lock().unwrap().push(text);
    Ok(())
  }
}

// #3283: a timer runs a calling-thread actor on the scheduler's thread, under
// the actor's `ctdLock`. A direct receive on another thread waits for that run
// instead of taking it for re-entry from the actor's own handler.
#[test]
fn direct_receive_waits_for_a_run_on_another_thread() {
  let time_factor = TestTimeFactor::from_env();
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let handled = Arc::new(Mutex::new(Vec::new()));
  let (entered_sender, entered) = channel();
  let (release, release_receiver) = channel();
  let release_receiver = Arc::new(Mutex::new(release_receiver));
  let target = Arc::new(TestActorRef::new(spec.system_mut(), {
    let handled = Arc::clone(&handled);
    move || HoldsItsRun {
      handled: Arc::clone(&handled),
      entered: entered_sender.clone(),
      release: Arc::clone(&release_receiver),
    }
  }));

  let (runner, sender) = (Arc::clone(&target), spec.system().dead_letters());
  let runner = thread::spawn(move || runner.tell("hold", sender));
  entered.recv_timeout(time_factor.dilated(Duration::from_secs(5))).expect("the sending thread runs the actor");

  let (returned_sender, returned) = channel();
  let direct = Arc::clone(&target);
  let direct = thread::spawn(move || returned_sender.send(catch_panic_text(|| direct.receive("direct"))).unwrap());
  let while_held = returned.recv_timeout(time_factor.dilated(Duration::from_millis(200)));

  release.send(()).unwrap();
  runner.join().expect("the sending thread ends");
  direct.join().expect("the direct receive ends");
  assert_eq!(while_held, Err(RecvTimeoutError::Timeout), "the direct receive must wait for the run");
  assert_eq!(returned.recv().unwrap(), None);
  assert_eq!(*handled.lock().unwrap(), ["hold", "direct"]);
  spec.terminate();
}

#[derive(Debug, PartialEq, Eq)]
struct Untold(u32);

struct UntoldPanicActor;

impl Actor for UntoldPanicActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic::panic_any(Untold(7));
  }
}

// TestActorRef.receive rethrows the actor's own exception; a failure that
// carries no text keeps its value, so a catcher outside sees no message.
#[test]
fn direct_receive_rethrows_a_panic_without_text_with_its_own_value() {
  let mut spec = FraktorSpec::new("TestActorRefRethrowsUntold");
  let target = TestActorRef::new(spec.system_mut(), || UntoldPanicActor);

  let payload = catch_unwind(AssertUnwindSafe(|| target.receive("boom"))).expect_err("the failure is rethrown");

  assert_eq!(payload.downcast_ref::<Untold>(), Some(&Untold(7)));
  spec.terminate();
}
