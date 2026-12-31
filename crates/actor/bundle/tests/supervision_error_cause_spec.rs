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

// Regression tests R1-R7 for #401: supervision failure `Error` events preserve
// the concrete thrown cause value and `TypeId` instead of hardcoding
// `"RuntimeException"` / `"Exception"`.
//
// Mirrors Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:418`
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:105-107, 215-234, 254-257, 298-301, 334-339`
// - `actor/src/main/scala/org/apache/pekko/event/Logging.scala:816-870`

use core::any::{Any, TypeId};
use core::cell::Cell;
use core::fmt;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorKilledError;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogClass, LogEvent, LogPublisher};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  CauseReadBusy, Directive, FailureCause, FailureKind, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
fn new_system(name: &str) -> ActorSystem {
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty())
}

fn subscribe_errors(system: &mut ActorSystem) -> Arc<Mutex<Vec<Error>>> {
  let seen: Arc<Mutex<Vec<Error>>> = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push(error.clone());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  seen
}

fn describe_errors<'a>(errors: impl IntoIterator<Item = &'a Error>) -> Vec<(String, Option<String>, String)> {
  errors
    .into_iter()
    .map(|error| {
      (
        String::from(error.log_source()),
        error.cause_name().map(String::from),
        String::from(error.message().expect("the event carries a message")),
      )
    })
    .collect()
}

struct MyCustomError {
  code: u32,
  detail: &'static str,
}

struct CustomPanicActor;

impl Actor for CustomPanicActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      panic::panic_any(MyCustomError { code: 42, detail: "boom" });
    };
    Ok(())
  }
}

#[test]
fn r1_custom_struct_panic_any_preserves_concrete_cause_value_and_type_id() {
  let mut system = new_system("CauseR1");
  let errors = subscribe_errors(&mut system);
  let actor = system.actor_of(Props::new(|| CustomPanicActor));
  let sender = system.dead_letters();

  actor.tell("fail", sender);
  system.run_until_idle();

  let recorded = errors.lock().unwrap();
  let source = actor.path().to_string();
  let from_actor: Vec<_> = recorded.iter().filter(|error| error.log_source() == source).collect();
  assert_eq!(
    from_actor.len(),
    1,
    "expected one Error from failing actor: {:?}",
    describe_errors(from_actor.iter().copied())
  );

  let error = from_actor[0];
  assert!(error.is_cause::<MyCustomError>());
  assert_eq!(error.cause_type_id(), Some(TypeId::of::<MyCustomError>()));
  assert_eq!(error.with_cause_ref::<MyCustomError, _>(|cause| (cause.code, cause.detail)), Ok(Some((42, "boom"))));
  assert_ne!(error.cause_name(), Some("RuntimeException"));
  assert_eq!(error.cause_name(), Some(core::any::type_name::<Box<dyn Any + Send>>()));
}

struct StrPanicActor;

impl Actor for StrPanicActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"fail"), "expected-str");
    Ok(())
  }
}

#[test]
fn r2_static_str_panic_preserves_cause_value_type_id_and_shared_arc() {
  let mut system = new_system("CauseR2");
  let errors = subscribe_errors(&mut system);
  let actor = system.actor_of(Props::new(|| StrPanicActor));
  let sender = system.dead_letters();

  actor.tell("fail", sender);
  system.run_until_idle();

  let recorded = errors.lock().unwrap();
  let source = actor.path().to_string();
  let from_actor: Vec<_> = recorded.iter().filter(|error| error.log_source() == source).collect();
  assert_eq!(
    from_actor.len(),
    1,
    "expected one Error from failing actor: {:?}",
    describe_errors(from_actor.iter().copied())
  );

  let error = from_actor[0];
  assert!(error.is_cause::<&'static str>());
  assert_eq!(error.cause_type_id(), Some(TypeId::of::<&'static str>()));
  assert_eq!(error.cause().and_then(|cause| cause.downcast_ref::<&'static str>().copied()), Some("expected-str"));
  assert_eq!(error.with_cause_ref::<&'static str, _>(|text| *text), Ok(Some("expected-str")));
  assert_eq!(error.cause_name(), Some(core::any::type_name::<&str>()));
  assert_eq!(error.message(), Some("expected-str"));
}

struct StringPanicActor {
  payload_address: Arc<AtomicUsize>,
}

impl Actor for StringPanicActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      let payload = String::from("expected-7");
      self.payload_address.store(payload.as_ptr() as usize, Ordering::SeqCst);
      panic::panic_any(payload);
    };
    Ok(())
  }
}

#[test]
fn r3_string_panic_preserves_cause_value_type_id_and_shared_arc() {
  let mut system = new_system("CauseR3");
  let errors = subscribe_errors(&mut system);
  let payload_address = Arc::new(AtomicUsize::new(0));
  let actor = system.actor_of(Props::new({
    let payload_address = Arc::clone(&payload_address);
    move || StringPanicActor { payload_address: Arc::clone(&payload_address) }
  }));
  let sender = system.dead_letters();

  actor.tell("fail", sender);
  system.run_until_idle();

  let recorded = errors.lock().unwrap();
  let source = actor.path().to_string();
  let from_actor: Vec<_> = recorded.iter().filter(|error| error.log_source() == source).collect();
  assert_eq!(
    from_actor.len(),
    1,
    "expected one Error from failing actor: {:?}",
    describe_errors(from_actor.iter().copied())
  );

  let error = from_actor[0];
  assert!(error.is_cause::<String>());
  assert_eq!(error.cause_type_id(), Some(TypeId::of::<String>()));
  assert_eq!(error.cause().and_then(|cause| cause.downcast_ref::<String>().cloned()), Some(String::from("expected-7")));
  assert_eq!(error.with_cause_ref::<String, _>(|text| text.clone()), Ok(Some(String::from("expected-7"))));
  assert_eq!(
    error.with_cause_ref::<String, _>(|text| text.as_ptr() as usize),
    Ok(Some(payload_address.load(Ordering::SeqCst)))
  );
  assert_eq!(error.cause_name(), Some(core::any::type_name::<String>()));
  assert_eq!(error.message(), Some("expected-7"));
}

struct MyDeciderError(u32);

struct DeciderPanicParent {
  strategy: SupervisorStrategy,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for DeciderPanicParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(Props::new(|| StrPanicActor), "child").expect("child spawns");
    *self.child_slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

#[test]
fn r4_decider_panic_preserves_cause_for_regular_parent_and_guardian() {
  // Regular parent decider panic.
  {
    let mut system = new_system("CauseR4Parent");
    let errors = subscribe_errors(&mut system);
    let child_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
    let strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| {
      panic::panic_any(MyDeciderError(99));
    });
    let parent = system.actor_of(Props::new({
      let child_slot = Arc::clone(&child_slot);
      move || DeciderPanicParent { strategy: strategy.clone(), child_slot: Arc::clone(&child_slot) }
    }));
    system.run_until_idle();

    let child = child_slot.lock().unwrap().clone().expect("child created");
    let sender = system.dead_letters();
    child.tell("fail", sender);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    let child_source = child.path().to_string();
    assert!(recorded.iter().all(|error| error.log_source() != child_source));
    let parent_source = parent.path().to_string();
    let decider_errors: Vec<_> = recorded
      .iter()
      .filter(|error| error.log_source() == parent_source && error.is_cause::<MyDeciderError>())
      .collect();
    assert_eq!(
      decider_errors.len(),
      1,
      "expected one MyDeciderError for parent: {:?}",
      describe_errors(recorded.iter())
    );
    let error = decider_errors[0];
    assert_eq!(error.cause_type_id(), Some(TypeId::of::<MyDeciderError>()));
    assert_eq!(error.with_cause_ref::<MyDeciderError, _>(|cause| cause.0), Ok(Some(99)));
    assert_ne!(error.cause_name(), Some("RuntimeException"));
  }

  // Guardian inline_decide panic.
  {
    let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
      SupervisorStrategy::one_for_one(3).with_decider(|_, _| {
        panic::panic_any(MyDeciderError(77));
      })
    }));
    let mut system = ActorSystem::with_setup("CauseR4Guardian", Arc::new(ChannelBoundary::new()), setup);
    let errors = subscribe_errors(&mut system);
    let actor = system.actor_of(Props::new(|| StrPanicActor));
    let sender = system.dead_letters();

    actor.tell("fail", sender);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    let child_source = actor.path().to_string();
    assert!(recorded.iter().all(|error| error.log_source() != child_source));
    let decider_errors: Vec<_> = recorded.iter().filter(|error| error.is_cause::<MyDeciderError>()).collect();
    assert_eq!(
      decider_errors.len(),
      2,
      "expected MyDeciderError from guardian inline_decide: {:?}",
      describe_errors(recorded.iter())
    );
    for error in decider_errors {
      assert_eq!(error.cause_type_id(), Some(TypeId::of::<MyDeciderError>()));
      assert_eq!(error.with_cause_ref::<MyDeciderError, _>(|cause| cause.0), Ok(Some(77)));
      assert_ne!(error.cause_name(), Some("RuntimeException"));
    }
  }
}

struct MyHookError(u32);

struct PostStopPanicActor;

impl Actor for PostStopPanicActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    panic::panic_any(MyHookError(11));
  }
}

struct ChildTerminatedHookParent {
  strategy: SupervisorStrategy,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for ChildTerminatedHookParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(Props::new(|| StrPanicActor), "kid").expect("kid spawns");
    *self.child_slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

#[test]
fn r5_post_stop_and_handle_child_terminated_panics_preserve_cause() {
  // post_stop panic.
  {
    let mut system = new_system("CauseR5PostStop");
    let errors = subscribe_errors(&mut system);
    let actor = system.actor_of(Props::new(|| PostStopPanicActor));
    system.run_until_idle();

    system.stop(&actor);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    let source = actor.path().to_string();
    let from_actor: Vec<_> = recorded.iter().filter(|error| error.log_source() == source).collect();
    assert_eq!(
      from_actor.len(),
      1,
      "expected one Error from post_stop panic: {:?}",
      describe_errors(from_actor.iter().copied())
    );
    let error = from_actor[0];
    assert!(error.is_cause::<MyHookError>());
    assert_eq!(error.cause_type_id(), Some(TypeId::of::<MyHookError>()));
    assert_eq!(error.with_cause_ref::<MyHookError, _>(|cause| cause.0), Ok(Some(11)));
    assert_ne!(error.cause_name(), Some("Exception"));
    assert_ne!(error.cause_name(), Some("RuntimeException"));
  }

  // handle_child_terminated panic.
  {
    let mut system = new_system("CauseR5ChildTerminated");
    let errors = subscribe_errors(&mut system);
    let child_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
    let strategy = SupervisorStrategy::one_for_one(3).with_child_terminated(|_context, _child, _siblings| {
      panic::panic_any(MyHookError(22));
    });
    let parent = system.actor_of(Props::new({
      let child_slot = Arc::clone(&child_slot);
      move || ChildTerminatedHookParent { strategy: strategy.clone(), child_slot: Arc::clone(&child_slot) }
    }));
    system.run_until_idle();

    let kid = child_slot.lock().unwrap().clone().expect("kid created");
    system.stop(&kid);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    let parent_source = parent.path().to_string();
    let hook_errors: Vec<_> =
      recorded.iter().filter(|error| error.log_source() == parent_source && error.is_cause::<MyHookError>()).collect();
    assert!(
      !hook_errors.is_empty(),
      "expected MyHookError from handle_child_terminated panic: {:?}",
      describe_errors(recorded.iter())
    );
    for error in hook_errors {
      assert_eq!(error.cause_type_id(), Some(TypeId::of::<MyHookError>()));
      assert_eq!(error.with_cause_ref::<MyHookError, _>(|cause| cause.0), Ok(Some(22)));
      assert_ne!(error.cause_name(), Some("RuntimeException"));
    }
    // The hook's own log carries the thrown value too, not only the failure
    // the parent reports afterwards.
    let hook_log = recorded
      .iter()
      .find(|error| error.log_source() == parent_source && error.message() == Some("handleChildTerminated failed"));
    assert!(
      hook_log.is_some_and(|error| error.is_cause::<MyHookError>()),
      "expected the handleChildTerminated log to carry the thrown value: {:?}",
      describe_errors(recorded.iter())
    );
  }
}

struct SendOnlyError(Cell<u32>);

struct SendOnlyPanicActor;

impl Actor for SendOnlyPanicActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      panic::panic_any(SendOnlyError(Cell::new(123)));
    };
    Ok(())
  }
}

#[test]
fn r6_send_only_non_sync_panic_payload_is_delivered_and_readable() {
  let mut system = new_system("CauseR6");
  let errors = subscribe_errors(&mut system);
  let actor = system.actor_of(Props::new(|| SendOnlyPanicActor));
  let sender = system.dead_letters();

  actor.tell("fail", sender);
  system.run_until_idle();

  let recorded = errors.lock().unwrap();
  let source = actor.path().to_string();
  let from_actor: Vec<_> = recorded.iter().filter(|error| error.log_source() == source).collect();
  assert_eq!(
    from_actor.len(),
    1,
    "expected one Error from !Sync panic: {:?}",
    describe_errors(from_actor.iter().copied())
  );

  let error = from_actor[0];
  assert!(error.is_cause::<SendOnlyError>());
  assert_eq!(error.cause_type_id(), Some(TypeId::of::<SendOnlyError>()));
  assert_eq!(error.with_cause_ref::<SendOnlyError, _>(|cause| cause.0.get()), Ok(Some(123)));
  assert!(error.cause().is_none(), "!Sync payload must not claim a shared Arc<dyn Any + Send + Sync>");
  assert_ne!(error.cause_name(), Some("RuntimeException"));
}

struct PreStartFailActor;

impl Actor for PreStartFailActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    panic!("init boom");
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct PreRestartFailActor;

impl Actor for PreRestartFailActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"fail"), "trigger pre_restart");
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    panic!("pre_restart boom");
  }
}

struct PostRestartFailActor {
  starts: Arc<AtomicUsize>,
}

impl Actor for PostRestartFailActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"fail"), "trigger post_restart");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    assert!(self.starts.fetch_add(1, Ordering::SeqCst) != 0, "post_restart boom");
    Ok(())
  }
}

#[derive(Debug)]
struct SharedCause(&'static str);

impl fmt::Display for SharedCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

#[test]
fn r7_wrapper_exceptions_and_log_publisher_error_do_not_regress() {
  // Kill -> ActorKilledException.
  {
    let mut system = new_system("CauseR7Kill");
    let errors = subscribe_errors(&mut system);
    let actor = system.actor_of(Props::new(|| StrPanicActor));
    let sender = system.dead_letters();

    actor.tell(Kill, sender);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    assert!(
      recorded.iter().any(|error| error.cause_name() == Some("ActorKilledException")),
      "Kill must still publish ActorKilledException: {:?}",
      describe_errors(recorded.iter())
    );
  }

  // pre_start panic -> ActorInitializationException.
  {
    let mut system = new_system("CauseR7PreStart");
    let errors = subscribe_errors(&mut system);
    let _actor = system.actor_of(Props::new(|| PreStartFailActor));
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    assert!(
      recorded.iter().any(|error| error.cause_name() == Some("ActorInitializationException")),
      "pre_start panic must still publish ActorInitializationException: {:?}",
      describe_errors(recorded.iter())
    );
  }

  // pre_restart panic -> PreRestartException.
  {
    let mut system = new_system("CauseR7PreRestart");
    let errors = subscribe_errors(&mut system);
    let actor = system.actor_of(Props::new(|| PreRestartFailActor));
    let sender = system.dead_letters();

    actor.tell("fail", sender);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    assert!(
      recorded.iter().any(|error| error.cause_name() == Some("PreRestartException")),
      "pre_restart panic must still publish PreRestartException: {:?}",
      describe_errors(recorded.iter())
    );
  }

  // post_restart panic -> PostRestartException.
  {
    let mut system = new_system("CauseR7PostRestart");
    let errors = subscribe_errors(&mut system);
    let starts = Arc::new(AtomicUsize::new(0));
    let actor = system.actor_of(Props::new({
      let starts = Arc::clone(&starts);
      move || PostRestartFailActor { starts: Arc::clone(&starts) }
    }));
    let sender = system.dead_letters();

    actor.tell("fail", sender);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    assert!(
      recorded.iter().any(|error| error.cause_name() == Some("PostRestartException")),
      "post_restart panic must still publish PostRestartException: {:?}",
      describe_errors(recorded.iter())
    );
  }

  // LogPublisher::error preserves Arc::ptr_eq identity and new cause accessors.
  {
    let mut system = new_system("CauseR7LogPublisher");
    let errors = subscribe_errors(&mut system);
    let stream = system.event_stream();
    let publisher = LogPublisher::new(&stream, "CauseR7Source", LogClass::new(0));
    let sent = Arc::new(SharedCause("shared-boom"));

    publisher.error(Arc::clone(&sent), "published {}", &[&"event"]);
    system.run_until_idle();

    let recorded = errors.lock().unwrap();
    assert_eq!(
      recorded.len(),
      1,
      "expected one Error from LogPublisher::error: {:?}",
      describe_errors(recorded.iter())
    );
    let error = &recorded[0];
    let delivered = error.cause().expect("LogPublisher::error must carry shared Arc cause");
    let delivered_typed = delivered.downcast::<SharedCause>().expect("cause downcasts to SharedCause");
    assert!(Arc::ptr_eq(&sent, &delivered_typed), "shared cause identity must match via Arc::ptr_eq");
    assert!(error.is_cause::<SharedCause>());
    assert_eq!(error.cause_type_id(), Some(TypeId::of::<SharedCause>()));
    assert_eq!(error.with_cause_ref::<SharedCause, _>(|cause| cause.0), Ok(Some("shared-boom")));
  }
}

struct OtherCause;

#[test]
fn r8_captured_loan_reports_busy_and_keeps_type_queries_stable() {
  let mut system = new_system("CauseR8");
  let errors = subscribe_errors(&mut system);
  let actor = system.actor_of(Props::new(|| SendOnlyPanicActor));
  let sender = system.dead_letters();
  actor.tell("fail", sender);
  system.run_until_idle();

  let error = {
    let recorded = errors.lock().unwrap();
    let source = actor.path().to_string();
    recorded.iter().find(|error| error.log_source() == source).cloned().expect("one Error from the !Sync panic")
  };

  // A value-less event answers Ok(None) and carries no type.
  let bare = Error::new(String::from("bare"), 0, "no cause");
  assert_eq!(bare.with_cause_ref::<SendOnlyError, _>(|_| ()), Ok(None));
  assert!(bare.cause_type_id().is_none());
  assert!(!bare.is_cause::<SendOnlyError>());

  // A type mismatch answers Ok(None) and never runs the callback.
  let mut ran = false;
  assert_eq!(
    error.with_cause_ref::<OtherCause, _>(|_| {
      ran = true;
    }),
    Ok(None)
  );
  assert!(!ran);

  // Same-thread reentry through a clone gets Busy, and the outer call returns it.
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(30));
  let (nested_tx, nested_rx) = mpsc::channel();
  let reentrant = error.clone();
  thread::spawn(move || {
    let clone = reentrant.clone();
    let nested =
      reentrant.with_cause_ref::<SendOnlyError, _>(|_| clone.with_cause_ref::<SendOnlyError, _>(|cause| cause.0.get()));
    nested_tx.send(nested).expect("the caller is waiting for the nested read");
  });
  let nested = nested_rx.recv_timeout(timeout).expect("the nested read must return");
  assert_eq!(nested, Ok(Some(Err(CauseReadBusy))));
  assert_eq!(error.with_cause_ref::<SendOnlyError, _>(|cause| cause.0.get()), Ok(Some(123)));

  // Another thread's loan is visible as Busy while type queries stay stable.
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let (held_tx, held_rx) = mpsc::channel();
  let holder_event = error.clone();
  thread::spawn(move || {
    let held = holder_event.with_cause_ref::<SendOnlyError, _>(|cause| {
      entered_tx.send(()).expect("the reader is waiting");
      match release_rx.recv() {
        | Ok(()) | Err(_) => {},
      }
      cause.0.get()
    });
    match held_tx.send(held) {
      | Ok(()) | Err(_) => {},
    }
  });
  entered_rx.recv_timeout(timeout).expect("the holder must enter the callback");
  let (contended_tx, contended_rx) = mpsc::channel();
  let contender = error.clone();
  thread::spawn(move || {
    assert!(contender.is_cause::<SendOnlyError>());
    assert_eq!(contender.cause_type_id(), Some(TypeId::of::<SendOnlyError>()));
    assert_eq!(contender.with_cause_ref::<OtherCause, _>(|_| ()), Ok(None));
    let contended = contender.with_cause_ref::<SendOnlyError, _>(|cause| cause.0.get());
    match contended_tx.send(contended) {
      | Ok(()) | Err(_) => {},
    }
  });
  let contended = contended_rx.recv_timeout(timeout).expect("the contended read must return");
  assert_eq!(contended, Err(CauseReadBusy));
  release_tx.send(()).expect("the holder is waiting");
  assert_eq!(held_rx.recv_timeout(timeout).expect("the holder must return"), Ok(Some(123)));
  assert_eq!(error.with_cause_ref::<SendOnlyError, _>(|cause| cause.0.get()), Ok(Some(123)));
}

struct DropProbe {
  value: Cell<u32>,
  drops: Arc<AtomicUsize>,
}

impl Drop for DropProbe {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
  }
}

struct ReaderPanic;

struct DropProbeActor {
  drops: Arc<AtomicUsize>,
}

impl Actor for DropProbeActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"fail") {
      panic::panic_any(DropProbe { value: Cell::new(1), drops: Arc::clone(&self.drops) });
    };
    Ok(())
  }
}

#[test]
fn r9_unwind_restores_the_same_value_and_drops_it_once() {
  let mut system = new_system("CauseR9");
  let errors = subscribe_errors(&mut system);
  let drops = Arc::new(AtomicUsize::new(0));
  let actor = system.actor_of(Props::new({
    let drops = Arc::clone(&drops);
    move || DropProbeActor { drops: Arc::clone(&drops) }
  }));
  let sender = system.dead_letters();
  actor.tell("fail", sender);
  system.run_until_idle();

  let error = {
    let recorded = errors.lock().unwrap();
    let source = actor.path().to_string();
    recorded.iter().find(|error| error.log_source() == source).cloned().expect("one Error from the DropProbe panic")
  };
  assert_eq!(drops.load(Ordering::SeqCst), 0, "the event must own the value");

  let mut address = 0usize;
  let panicked = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    let _read = error.with_cause_ref::<DropProbe, _>(|cause| {
      address = cause as *const DropProbe as usize;
      cause.value.set(7);
      panic::panic_any(ReaderPanic);
    });
  }));
  let thrown = panicked.expect_err("the reader panic must reach the caller");
  assert!(thrown.is::<ReaderPanic>());
  assert_eq!(drops.load(Ordering::SeqCst), 0, "the value must survive the unwind");
  let reread = error.with_cause_ref::<DropProbe, _>(|cause| (cause as *const DropProbe as usize, cause.value.get()));
  assert_eq!(reread, Ok(Some((address, 7))));

  drop(error);
  drop(errors);
  drop(system);
  assert_eq!(drops.load(Ordering::SeqCst), 1, "the value must be dropped exactly once");
}

#[test]
fn r10_shared_cause_reads_concurrently_without_a_loan() {
  let mut system = new_system("CauseR10");
  let errors = subscribe_errors(&mut system);
  let stream = system.event_stream();
  let publisher = LogPublisher::new(&stream, "CauseR10Source", LogClass::new(0));
  let sent = Arc::new(SharedCause("shared-parallel"));

  publisher.error(Arc::clone(&sent), "published {}", &[&"event"]);
  system.run_until_idle();

  let error = {
    let recorded = errors.lock().unwrap();
    assert_eq!(
      recorded.len(),
      1,
      "expected one Error from LogPublisher::error: {:?}",
      describe_errors(recorded.iter())
    );
    recorded[0].clone()
  };

  let (entered_a_tx, entered_a_rx) = mpsc::channel();
  let (release_a_tx, release_a_rx) = mpsc::channel();
  let (entered_b_tx, entered_b_rx) = mpsc::channel();
  let (release_b_tx, release_b_rx) = mpsc::channel();

  let a_event = error.clone();
  let a = thread::spawn(move || {
    a_event.with_cause_ref::<SharedCause, _>(|cause| {
      entered_a_tx.send(()).expect("reader A is waiting");
      release_a_rx.recv().expect("reader A releases");
      cause.0
    })
  });
  let b_event = error.clone();
  let b = thread::spawn(move || {
    b_event.with_cause_ref::<SharedCause, _>(|cause| {
      entered_b_tx.send(()).expect("reader B is waiting");
      release_b_rx.recv().expect("reader B releases");
      cause.0
    })
  });

  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(30));
  let entered = entered_a_rx.recv_timeout(timeout).is_ok() && entered_b_rx.recv_timeout(timeout).is_ok();
  if !entered {
    drop(release_a_tx);
    drop(release_b_tx);
    drop(a.join());
    drop(b.join());
    panic!("a shared reader did not enter the callback");
  }
  release_a_tx.send(()).expect("reader A is waiting");
  release_b_tx.send(()).expect("reader B is waiting");
  assert_eq!(a.join().expect("reader A returns"), Ok(Some("shared-parallel")));
  assert_eq!(b.join().expect("reader B returns"), Ok(Some("shared-parallel")));

  let delivered = error.cause().expect("the shared cause is kept");
  let typed = delivered.downcast::<SharedCause>().expect("the shared cause downcasts");
  assert!(Arc::ptr_eq(&sent, &typed), "the shared allocation must be the one the logger sent");
}

// #714: a `Kill` fails the actor with an ActorKilledException
// (ActorCell.scala:521, Actor.scala:177); the parent's decider and the
// `Error` event the parent publishes carry that one value.
#[test]
fn r11_kill_hands_the_same_actor_killed_error_to_the_decider_and_the_event() {
  struct KillParent {
    decided: Arc<Mutex<Vec<bool>>>,
    child: Arc<Mutex<Option<ActorRef>>>,
  }

  impl Actor for KillParent {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let child = context.actor_of(Props::new(|| StrPanicActor), "killed").expect("start the child");
      *self.child.lock().unwrap() = Some(child);
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      let decided = Arc::clone(&self.decided);
      SupervisorStrategy::default_strategy().with_decider(move |child, cause| {
        decided.lock().unwrap().push(cause.is::<ActorKilledError>());
        SupervisorStrategy::default_decider(child, cause)
      })
    }
  }

  let mut system = new_system("CauseR11Kill");
  let errors = subscribe_errors(&mut system);
  let decided = Arc::new(Mutex::new(Vec::new()));
  let child_slot = Arc::new(Mutex::new(None));
  system.actor_of(Props::new({
    let (decided, child_slot) = (Arc::clone(&decided), Arc::clone(&child_slot));
    move || KillParent { decided: Arc::clone(&decided), child: Arc::clone(&child_slot) }
  }));
  system.run_until_idle();
  let child = child_slot.lock().unwrap().clone().expect("the parent started its child");

  child.tell(Kill, system.dead_letters());
  system.run_until_idle();

  assert_eq!(*decided.lock().unwrap(), vec![true], "the decider reads an ActorKilledError");
  let recorded = errors.lock().unwrap();
  let killed = recorded
    .iter()
    .find(|error| error.cause_name() == Some("ActorKilledException"))
    .unwrap_or_else(|| panic!("Kill publishes ActorKilledException: {:?}", describe_errors(recorded.iter())));
  assert!(killed.is_cause::<ActorKilledError>());
  assert_eq!(
    killed.with_cause_ref::<ActorKilledError, _>(|cause| cause.message().to_string()),
    Ok(Some(String::from("Kill")))
  );
}

struct MessageReadingParent {
  strategy: SupervisorStrategy,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for MessageReadingParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let custom = context.actor_of(Props::new(|| CustomPanicActor), "custom").expect("child spawns");
    let text = context.actor_of(Props::new(|| StrPanicActor), "text").expect("child spawns");
    *self.child_slot.lock().unwrap() = Some(custom.clone());
    custom.tell("fail", context.self_ref());
    text.tell("fail", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

/// The name of a failed child and the message its cause carries.
type ChildMessage = (String, Option<String>);

// A Throwable thrown without a message has a null getMessage. A panic whose
// value carries no text is that failure here: the cause the decider reads
// has no message, where a panic with text keeps it.
#[test]
fn r12_panic_without_text_reaches_the_decider_without_a_message() {
  let mut system = new_system("CauseR9");
  let seen: Arc<Mutex<Vec<ChildMessage>>> = Arc::new(Mutex::new(Vec::new()));
  let strategy = SupervisorStrategy::one_for_one(3).with_decider({
    let seen = Arc::clone(&seen);
    move |child, cause| {
      seen.lock().unwrap().push((child.path().name().to_string(), cause.message().map(String::from)));
      Directive::Resume
    }
  });
  let child_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  system.actor_of(Props::new({
    let child_slot = Arc::clone(&child_slot);
    move || MessageReadingParent { strategy: strategy.clone(), child_slot: Arc::clone(&child_slot) }
  }));
  system.run_until_idle();

  let mut seen = seen.lock().unwrap().clone();
  seen.sort();
  assert_eq!(seen, vec![(String::from("custom"), None), (String::from("text"), Some(String::from("expected-str")))]);
}

// #714: `postRestart(reason)` receives the cause the restart answered, the
// value the parent's decider saw (dungeon/FaultHandling.scala:286-292,
// `freshActor.aroundPostRestart(cause)`). A failed `postRestart` makes the
// next restart answer a PostRestartException whose cause is the value
// `postRestart` raised and whose original cause is the first failure.
#[test]
fn r13_post_restart_receives_the_cause_the_decider_saw() {
  // kind, message, the code of the value, the code of the wrapped cause, and
  // the message of the original cause.
  type Seen = (FailureKind, Option<String>, Option<u32>, Option<u32>, Option<String>);

  fn code_of(cause: &FailureCause) -> Option<u32> {
    cause.with_ref::<MyCustomError, _>(|error| error.code).expect("no other reader holds the value")
  }

  fn seen(cause: &FailureCause) -> Seen {
    (
      cause.kind(),
      cause.message().map(String::from),
      code_of(cause),
      cause.cause().and_then(code_of),
      cause.original_cause().and_then(|original| original.message().map(String::from)),
    )
  }

  struct Restarting {
    post_restarts: Arc<Mutex<Vec<Seen>>>,
    post_restart_calls: Arc<AtomicUsize>,
  }

  impl Actor for Restarting {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.downcast_ref::<&'static str>() == Some(&"fail") {
        panic::panic_any(MyCustomError { code: 7, detail: "receive" });
      };
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
      self.post_restarts.lock().unwrap().push(seen(reason));
      if self.post_restart_calls.fetch_add(1, Ordering::SeqCst) == 0 {
        panic::panic_any(MyCustomError { code: 8, detail: "post_restart" });
      };
      Ok(())
    }
  }

  struct RestartingParent {
    decided: Arc<Mutex<Vec<Seen>>>,
    child_props: Props,
    child: Arc<Mutex<Option<ActorRef>>>,
  }

  impl Actor for RestartingParent {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let child = context.actor_of(self.child_props.clone(), "restarting").expect("start the child");
      *self.child.lock().unwrap() = Some(child);
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      let decided = Arc::clone(&self.decided);
      SupervisorStrategy::default_strategy().with_decider(move |_child, cause| {
        decided.lock().unwrap().push(seen(cause));
        Directive::Restart
      })
    }
  }

  let mut system = new_system("CauseR12PostRestart");
  let decided = Arc::new(Mutex::new(Vec::new()));
  let post_restarts = Arc::new(Mutex::new(Vec::new()));
  let child_slot = Arc::new(Mutex::new(None));
  let child_props = {
    let (post_restarts, calls) = (Arc::clone(&post_restarts), Arc::new(AtomicUsize::new(0)));
    Props::new(move || Restarting { post_restarts: Arc::clone(&post_restarts), post_restart_calls: Arc::clone(&calls) })
  };
  system.actor_of(Props::new({
    let (decided, child_slot) = (Arc::clone(&decided), Arc::clone(&child_slot));
    move || RestartingParent {
      decided: Arc::clone(&decided),
      child_props: child_props.clone(),
      child: Arc::clone(&child_slot),
    }
  }));
  system.run_until_idle();
  let child = child_slot.lock().unwrap().clone().expect("the parent started its child");

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  let decided = decided.lock().unwrap().clone();
  let post_restarts = post_restarts.lock().unwrap().clone();
  assert_eq!(post_restarts, decided, "post_restart sees each cause the decider saw, in order");
  assert_eq!(post_restarts.len(), 2, "the failed post_restart is restarted once more: {post_restarts:?}");
  let (first_kind, first_message, first_code, _, _) = &post_restarts[0];
  assert_eq!((*first_kind, *first_code), (FailureKind::MessageHandling, Some(7)));
  let (second_kind, _, second_code, wrapped_code, original_message) = &post_restarts[1];
  assert_eq!((*second_kind, *second_code, *wrapped_code), (FailureKind::PostRestart, None, Some(8)));
  assert_eq!(original_message, first_message);
}
