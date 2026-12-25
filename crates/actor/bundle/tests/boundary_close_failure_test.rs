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

// #635: a custom shard boundary whose `close` unwinds must not keep the system
// from ending. Pekko closes its scheduler from a termination callback
// (`ActorSystem.scala:1093`), runs it once, and chains the callbacks with
// `andThen` (`ActorSystem.scala:1354`), so a callback that throws neither
// keeps `whenTerminated` from completing nor runs again. A message sent to a
// terminated system goes to dead letters and is not kept.
//
// The fixture boundary carries envelopes like the standard channel boundary,
// and its `close` panics before it closes the transport for a set number of
// attempts. A payload counts its own drop, so a test sees whether a message
// is released or kept without reading the boundary's internals.
//
// A system whose boundary supplies the standard catcher catches the panic,
// logs it as an `Error` and ends within `terminate`, as Pekko does. A system
// without a catcher, as on the `no_std` kernel, cannot catch it: the panic
// reaches the caller, the system still ends, and it skips polling the
// boundary during the unwind, so an envelope still in the boundary when the
// close runs stays there until the next drive (an environment difference in
// docs/pekko-differences.md).

use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::{actor_selection::ActorSelection, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::supervision::FailureCatcher;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any::Any;
const ALWAYS: usize = usize::MAX;

struct CloseFailingBoundary {
  transport: ChannelBoundary,
  attempts: AtomicUsize,
  failing_attempts: usize,
  catches: bool,
  // While set, the boundary hands nothing out until its `close` has been
  // tried, as a transport with an envelope still in flight would: the
  // system's own drives during the end then leave the envelope where it is.
  hold_until_close: AtomicBool,
}

impl CloseFailingBoundary {
  fn attempts(&self) -> usize {
    self.attempts.load(Ordering::SeqCst)
  }

  fn holding(&self) -> bool {
    self.hold_until_close.load(Ordering::SeqCst) && self.attempts() == 0
  }

  fn key(self: &Arc<Self>) -> usize {
    Arc::as_ptr(self) as *const () as usize
  }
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
    let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
    assert!(attempt >= self.failing_attempts, "the boundary's close is interrupted (attempt {attempt})");
    self.transport.close();
  }
}

// A boundary whose `close` returns but whose `poll` panics once it has been
// closed, as a transport broken by its own shutdown might.
struct PollFailingBoundary {
  transport: ChannelBoundary,
  closed: AtomicBool,
}

impl ShardBoundary for PollFailingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    assert!(!self.closed.load(Ordering::SeqCst), "the boundary's poll fails after close");
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.closed.store(true, Ordering::SeqCst);
    self.transport.close();
  }
}

// A payload that counts how many times it has been dropped.
struct Released(Arc<AtomicUsize>);

impl Drop for Released {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

fn payload() -> (Released, Arc<AtomicUsize>) {
  let count = Arc::new(AtomicUsize::new(0));
  (Released(Arc::clone(&count)), count)
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn system_on(name: &str, failing_attempts: usize, catches: bool) -> (ActorSystem, Arc<CloseFailingBoundary>) {
  let boundary = Arc::new(CloseFailingBoundary {
    transport: ChannelBoundary::new(),
    attempts: AtomicUsize::new(0),
    failing_attempts,
    catches,
    hold_until_close: AtomicBool::new(false),
  });
  let system = ActorSystem::new(name, boundary.clone());
  (system, boundary)
}

// A system without a catcher, as on the `no_std` kernel: the boundary's
// panic reaches the caller.
fn system_closing_with(name: &str, failing_attempts: usize) -> (ActorSystem, Arc<CloseFailingBoundary>) {
  system_on(name, failing_attempts, false)
}

// A system with the standard catcher, as `ChannelBoundary` supplies on std.
fn system_catching_with(name: &str, failing_attempts: usize) -> (ActorSystem, Arc<CloseFailingBoundary>) {
  system_on(name, failing_attempts, true)
}

// Counts the callbacks registered with `register_on_termination` that ran.
fn count_termination_callbacks(system: &ActorSystem) -> Arc<AtomicUsize> {
  let runs = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&runs);
  system
    .register_on_termination(move || {
      counter.fetch_add(1, Ordering::SeqCst);
    })
    .expect("a running system accepts a termination callback");
  runs
}

#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<String>>,
}

impl ErrorSink {
  fn errors(&self) -> Vec<String> {
    self.errors.lock().expect("the sink lock is not poisoned").clone()
  }
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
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

// Terminates the system and drives it once more, letting the boundary's
// panics unwind to this caller.
fn terminate_and_drive(system: &mut ActorSystem) {
  catch_unwind(AssertUnwindSafe(|| {
    system.terminate_and_run();
  }))
  .ok();
  catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).ok();
}

// Drives the system until its boundary holds nothing; each drive of a
// terminated system takes one envelope and drops it.
fn drive_until_the_boundary_is_empty(system: &mut ActorSystem, boundary: &CloseFailingBoundary) {
  for _ in 0..64 {
    if !boundary.has_pending() {
      return;
    }
    catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect("a later drive does not try the close again");
  }
  panic!("the boundary still holds envelopes after 64 drives");
}

fn drop_system(system: ActorSystem) {
  catch_unwind(AssertUnwindSafe(move || drop(system))).ok();
}

// The handles whose messages find no mailbox: a guardian, whose messages the
// system carries over its own boundary, and a selection and a path that
// resolve to no actor.
struct BoundaryHandles {
  selection: ActorSelection,
  nobody: ActorRef,
  user_guardian: ActorRef,
  sender: ActorRef,
}

impl BoundaryHandles {
  fn of(system: &mut ActorSystem) -> Self {
    let nobody_path = system.dead_letters().path().with_child("nobody");
    let anchor = system.actor_of(Props::new(|| Idle));
    Self {
      selection: system.actor_selection(&nobody_path),
      nobody: system.resolve_actor_ref(&nobody_path),
      user_guardian: system.resolve_actor_ref(&anchor.path().parent()),
      sender: system.dead_letters(),
    }
  }

  // Sends one payload through each handle and returns, per handle, whether
  // the payload was released by the time the send returned.
  fn sends_released(&self) -> [(&'static str, bool); 3] {
    let (to_selection, selection) = payload();
    self.selection.tell(to_selection, self.sender.clone());
    let (to_nobody, nobody) = payload();
    self.nobody.tell(to_nobody, self.sender.clone());
    let (to_guardian, guardian) = payload();
    self.user_guardian.tell(to_guardian, self.sender.clone());
    [
      ("selection", selection.load(Ordering::SeqCst) == 1),
      ("unresolved path", nobody.load(Ordering::SeqCst) == 1),
      ("user guardian", guardian.load(Ordering::SeqCst) == 1),
    ]
  }
}

const ALL_RELEASED: [(&str, bool); 3] = [("selection", true), ("unresolved path", true), ("user guardian", true)];

#[test]
fn an_interrupted_close_still_completes_termination() {
  let (mut system, _boundary) = system_closing_with("InterruptedCloseCompletes", ALWAYS);
  let ended = system.when_terminated();

  terminate_and_drive(&mut system);

  assert!(ended.is_completed(), "the end of the system completes although the boundary's close unwound");
  drop_system(system);
}

#[test]
fn a_message_sent_after_an_interrupted_close_is_not_kept() {
  let (mut system, _boundary) = system_closing_with("InterruptedCloseRefusesSends", ALWAYS);
  let handles = BoundaryHandles::of(&mut system);

  terminate_and_drive(&mut system);

  assert_eq!(
    handles.sends_released(),
    ALL_RELEASED,
    "a message sent to a terminated system is released at once, not kept by a boundary whose close unwound"
  );
  drop_system(system);
}

#[test]
fn an_envelope_accepted_before_an_interrupted_close_is_released() {
  let (mut system, boundary) = system_catching_with("InterruptedCloseReleasesAccepted", ALWAYS);
  let handles = BoundaryHandles::of(&mut system);
  let (accepted, released) = payload();
  boundary.post(Envelope::new(handles.user_guardian.clone(), Message::new(accepted), handles.sender));

  terminate_and_drive(&mut system);

  assert_eq!(
    released.load(Ordering::SeqCst),
    1,
    "the envelope the boundary took before the end is released once the system has ended"
  );
  drop_system(system);
}

#[test]
fn dropping_a_system_whose_close_is_interrupted_completes_termination() {
  let (system, _boundary) = system_closing_with("DroppedInterruptedClose", 1);
  let ended = system.when_terminated();

  drop_system(system);

  assert!(ended.is_completed(), "dropping the system ends it although the boundary's close unwound once");
}

#[test]
fn an_interrupted_close_is_not_attempted_again() {
  let (mut system, boundary) = system_closing_with("InterruptedCloseOnce", 1);

  terminate_and_drive(&mut system);
  drop_system(system);

  assert_eq!(
    boundary.attempts(),
    1,
    "the system tries the boundary's close once, as Pekko runs a termination callback once"
  );
}

#[test]
fn a_termination_callback_runs_although_close_is_interrupted() {
  let (mut system, _boundary) = system_closing_with("InterruptedCloseRunsCallbacks", 1);
  let runs = count_termination_callbacks(&system);

  terminate_and_drive(&mut system);

  assert_eq!(
    runs.load(Ordering::SeqCst),
    1,
    "a registered callback runs once although the boundary's close unwound, as Pekko's callbacks run past one that throws"
  );
  drop_system(system);
}

#[test]
fn a_caught_close_failure_ends_the_system_within_terminate() {
  let (mut system, boundary) = system_catching_with("CaughtCloseEnds", ALWAYS);
  let runs = count_termination_callbacks(&system);

  let returned = catch_unwind(AssertUnwindSafe(|| system.terminate_and_run()));

  let ended = returned.expect("a caught close failure does not reach the caller of terminate");
  assert!(ended.is_completed(), "the end completes within terminate, with no further drive");
  assert_eq!(runs.load(Ordering::SeqCst), 1, "the termination callback runs within terminate");
  assert_eq!(boundary.attempts(), 1);
  drop_system(system);
  assert_eq!(boundary.attempts(), 1);
}

#[test]
fn a_caught_close_failure_is_logged_as_an_error() {
  let (mut system, _boundary) = system_catching_with("CaughtCloseLogged", ALWAYS);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(sink.clone());

  catch_unwind(AssertUnwindSafe(|| {
    system.terminate_and_run();
  }))
  .expect("a caught close failure does not reach the caller of terminate");

  let errors: Vec<String> =
    sink.errors().into_iter().filter(|error| error.contains("the shard boundary failed to close")).collect();
  assert_eq!(errors.len(), 1, "the close failure is logged once as an Error: {errors:?}");
  assert!(errors[0].contains("the boundary's close is interrupted (attempt 0)"), "the log names the panic: {errors:?}");
  drop_system(system);
}

#[test]
fn dropping_a_system_whose_close_fails_under_a_catcher_ends_it() {
  let (system, boundary) = system_catching_with("DroppedCaughtClose", ALWAYS);
  let ended = system.when_terminated();
  let runs = count_termination_callbacks(&system);

  catch_unwind(AssertUnwindSafe(move || drop(system))).expect("a caught close failure does not unwind out of drop");

  assert!(ended.is_completed());
  assert_eq!(runs.load(Ordering::SeqCst), 1);
  assert_eq!(boundary.attempts(), 1);
}

// Pins the environment difference: without a catcher the system skips
// polling the boundary while the close unwinds, so an envelope still in the
// boundary when the close runs stays there until the next drives take it and
// drop it.
#[test]
fn without_a_catcher_an_envelope_accepted_before_the_close_waits_for_the_next_drive() {
  let (mut system, boundary) = system_closing_with("UncaughtCloseKeepsAccepted", ALWAYS);
  let ended = system.when_terminated();
  let handles = BoundaryHandles::of(&mut system);
  // The envelope below is still in flight in the boundary when the end
  // tries its close, so the end's own drives do not take it.
  system.run_until_idle();
  boundary.hold_until_close.store(true, Ordering::SeqCst);
  let (accepted, released) = payload();
  boundary.post(Envelope::new(handles.user_guardian.clone(), Message::new(accepted), handles.sender));

  let unwound = catch_unwind(AssertUnwindSafe(|| {
    system.terminate_and_run();
  }));

  assert!(unwound.is_err(), "without a catcher the boundary's panic reaches the caller");
  assert!(ended.is_completed(), "the end completes although the close unwound");
  assert_eq!(released.load(Ordering::SeqCst), 0, "the unwind does not poll the boundary");
  assert!(boundary.has_pending());

  drive_until_the_boundary_is_empty(&mut system, &boundary);

  assert_eq!(released.load(Ordering::SeqCst), 1, "the next drives take the envelope and drop it");
  assert_eq!(boundary.attempts(), 1);
  drop_system(system);
}

#[test]
fn a_poll_that_panics_after_the_close_still_ends_the_system() {
  let boundary = Arc::new(PollFailingBoundary { transport: ChannelBoundary::new(), closed: AtomicBool::new(false) });
  let mut system = ActorSystem::new("PollFailsAfterClose", boundary);
  let ended = system.when_terminated();

  catch_unwind(AssertUnwindSafe(|| {
    system.terminate_and_run();
  }))
  .ok();

  assert!(ended.is_completed(), "the end completes although the boundary's poll unwound after its close");
  drop_system(system);
}

// The controls below pass before the fix and must keep passing after it.

#[test]
fn a_close_that_returns_ends_the_system_once() {
  let (mut system, boundary) = system_closing_with("ReturningClose", 0);
  let ended = system.when_terminated();
  let handles = BoundaryHandles::of(&mut system);
  let (accepted, released) = payload();
  boundary.post(Envelope::new(handles.user_guardian.clone(), Message::new(accepted), handles.sender.clone()));

  terminate_and_drive(&mut system);

  assert!(ended.is_completed());
  assert_eq!(released.load(Ordering::SeqCst), 1);
  assert_eq!(handles.sends_released(), ALL_RELEASED);
  drop_system(system);
  assert_eq!(boundary.attempts(), 1);
}

#[test]
fn dropping_a_system_whose_close_returns_ends_it_once() {
  let (system, boundary) = system_closing_with("DroppedReturningClose", 0);
  let ended = system.when_terminated();

  drop_system(system);

  assert!(ended.is_completed());
  assert_eq!(boundary.attempts(), 1);
}

#[test]
fn a_close_interrupted_once_ends_the_system_by_the_next_drive() {
  let (mut system, _boundary) = system_closing_with("CloseInterruptedOnce", 1);
  let ended = system.when_terminated();
  let handles = BoundaryHandles::of(&mut system);

  terminate_and_drive(&mut system);

  assert!(ended.is_completed());
  assert_eq!(handles.sends_released(), ALL_RELEASED);
  drop_system(system);
}

#[test]
fn mailbox_and_function_ref_sends_after_an_interrupted_close_are_released() {
  let (mut system, _boundary) = system_closing_with("InterruptedCloseOwnRoutes", ALWAYS);
  let actor = system.actor_of(Props::new(|| Idle));
  let handled = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&handled);
  let function = system.function_ref("function", move |_reference, message| {
    if message.downcast_ref::<Released>().is_some() {
      counter.fetch_add(1, Ordering::SeqCst);
    }
  });
  let sender = system.dead_letters();

  terminate_and_drive(&mut system);

  let (to_actor, actor_released) = payload();
  actor.tell(to_actor, sender.clone());
  let (to_function, function_released) = payload();
  function.tell(to_function, sender);
  assert_eq!(actor_released.load(Ordering::SeqCst), 1, "a mailbox send after the end is released");
  assert_eq!(function_released.load(Ordering::SeqCst), 1, "a function reference send after the end is released");
  assert_eq!(handled.load(Ordering::SeqCst), 0, "a function reference does not handle a send after the end");
  drop_system(system);
}

#[test]
fn the_shard_key_stays_the_injected_boundary_across_an_interrupted_close() {
  let (mut system, boundary) = system_closing_with("InterruptedCloseKey", ALWAYS);
  assert_eq!(system.shard_key(), boundary.key());

  terminate_and_drive(&mut system);

  assert_eq!(system.shard_key(), boundary.key());
  drop_system(system);
}
