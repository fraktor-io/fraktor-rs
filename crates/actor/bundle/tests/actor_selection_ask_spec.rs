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

// Regression tests for Issue #569: `ActorSelection::ask`, `ask_with_timeout`,
// `resolve_one`, `ResolveOneFuture`, and `ActorNotFound`.
//
// Mirrors Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala` (`resolveOne`, `ActorNotFound`)
// - `actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala` (`AskableActorSelection`)
// - `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSelectionSpec.scala`
// - `actor-tests/src/test/scala/org/apache/pekko/pattern/AskSpec.scala`

use core::any::type_name;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::{
  actor_selection::{ResolveOneError, ResolveOneFuture},
  Actor, ActorContext, ActorIdentity, Identify, PoisonPill, Props, Terminated,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct SpawnChild(String);

struct ParentActor;

impl Actor for ParentActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SpawnChild(name)) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(echo_actor_props(), name).expect("spawn child");
      context.sender().tell(child, context.self_ref());
    };
    Ok(())
  }
}

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

/// A system whose default dispatcher runs its actors on a pool of threads and
/// that nothing on the test thread drives.
fn pooled_system(name: &str, boundary: Arc<ChannelBoundary>) -> ActorSystem {
  let factory = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, boundary, setup)
}

fn root_of(system: &ActorSystem) -> ActorPath {
  system.dead_letters().path().parent()
}

#[test]
fn r1_selection_ask_succeeds_with_wait_driver_and_manual_drive() {
  // With wait driver attached
  {
    let mut system = new_system("SelectionAskDriverSpec");
    attach_wait_driver(&system);
    let echo = system.actor_of_named(echo_actor_props(), "echo").expect("spawn echo");
    let selection = system.actor_selection(&echo.path());

    let reply = selection.ask("ping").await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
    assert_eq!(reply, "ping");
  }

  // With manual driving (no wait driver)
  {
    let mut system = new_system("SelectionAskManualSpec");
    let echo = system.actor_of_named(echo_actor_props(), "echo").expect("spawn echo");
    let selection = system.actor_selection(&echo.path());
    let mut recipient = TestProbe::new(&mut system);

    let future = selection.ask("pong");
    future.pipe_to(recipient.ref_handle());
    system.run_until_idle();
    assert!(future.is_completed(), "reply should complete the ask after run_until_idle");
    let reply = future.try_await_result(Duration::ZERO).expect("reply should be ready");
    assert_eq!(reply, "pong");
    recipient.expect_msg(&"pong");
    recipient.expect_no_message(Duration::ZERO);
  }
}

#[test]
fn r2_selection_ask_with_timeout_expires_on_silent_actor() {
  let mut system = new_system("SelectionAskTimeoutSpec");
  attach_wait_driver(&system);
  let mut silent = TestProbe::new(&mut system);
  let selection = system.actor_selection(&silent.ref_handle().path());

  let timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(40));
  let started = Instant::now();
  let future = selection.ask_with_timeout("ping", Timeout::new(timeout));
  silent.expect_msg(&"ping");
  let replier = silent.last_message().sender().clone();
  silent.watch(&replier);
  let terminated = silent.expect_msg_type::<Terminated>();
  assert_eq!(terminated.target(), &replier);
  assert!(terminated.existence_confirmed());
  assert!(!terminated.address_terminated());

  assert!(started.elapsed() >= timeout, "elapsed {:?} should be at least {:?}", started.elapsed(), timeout);
  let outcome = future.try_await_result(Duration::ZERO);
  assert!(matches!(outcome, Err(AskError::AskTimedOut(_))), "expected AskTimedOut, got {outcome:?}");
}

#[test]
fn selection_ask_with_zero_timeout_does_not_deliver_message() {
  let mut system = new_system("SelectionAskZeroTimeoutSpec");
  let mut target = TestProbe::new(&mut system);
  let selection = system.actor_selection(&target.ref_handle().path());

  let ask = selection.ask_with_timeout("question", Timeout::new(Duration::ZERO));
  match ask.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(
      cause.to_string(),
      format!("Timeout length must be positive, question not sent to [{selection}]. Message of type [&str].")
    ),
    | other => panic!("expected the zero timeout to fail the ask, got {other:?}"),
  }
  system.run_until_idle();
  target.expect_no_message(Duration::ZERO);
}

#[test]
fn r3_selection_ask_with_identify_returns_actor_identity() {
  let mut system = new_system("SelectionAskIdentifySpec");
  attach_wait_driver(&system);
  let echo = system.actor_of_named(echo_actor_props(), "select-echo").expect("spawn echo");
  let selection = system.actor_selection(&echo.path());

  let reply =
    selection.ask(Identify::new(42_u32)).await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  let identity = reply.downcast_ref::<ActorIdentity>().expect("reply should be ActorIdentity");
  assert_eq!(identity.correlation_id().downcast_ref::<u32>(), Some(&42_u32));
  assert_eq!(identity.actor_ref(), Some(&echo));
}

#[test]
fn r4_resolve_one_matches_single_actor_child_and_user_guardian() {
  let mut system = new_system("ResolveOneSingleSpec");
  attach_wait_driver(&system);

  let parent = system.actor_of_named(Props::new(|| ParentActor), "parent").expect("spawn parent");
  let child_msg = parent
    .ask(SpawnChild(String::from("child")))
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  let child = child_msg.downcast_ref::<ActorRef>().expect("parent replies with child ActorRef").clone();

  let parent_resolved = system
    .actor_selection(&parent.path())
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("parent should resolve");
  assert_eq!(parent_resolved, parent);

  let child_resolved = system
    .actor_selection(&child.path())
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("child should resolve");
  assert_eq!(child_resolved, child);

  let user_path = root_of(&system).with_child("user");
  let user_resolved = system
    .actor_selection(&user_path)
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("user guardian should resolve");
  assert_eq!(user_resolved.path(), user_path);

  // Manual driving path (without wait driver)
  let mut manual_system = new_system("ResolveOneManualSpec");
  let target = manual_system.actor_of_named(echo_actor_props(), "target").expect("spawn target");
  let future: ResolveOneFuture = manual_system
    .actor_selection(&target.path())
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))));
  manual_system.run_until_idle();
  assert!(future.is_completed());
  assert_eq!(future.try_await_result(Duration::ZERO), Ok(target));
}

#[test]
fn r5_resolve_one_returns_actor_not_found_immediately_for_missing_and_stopped() {
  let mut spec = FraktorSpec::new("ResolveOneNotFoundSpec");
  attach_wait_driver(spec.system());

  // Non-existing path
  let missing_path = root_of(spec.system()).with_child("user").with_child("missing");
  let missing_selection = spec.system().actor_selection(&missing_path);
  let started = Instant::now();
  let err = missing_selection
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(2))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
    .expect_err("missing path must fail with ActorNotFound");
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_millis(500)),
    "should fail immediately, took {:?}",
    started.elapsed()
  );
  assert_eq!(err.not_found().expect("an ActorNotFound").path(), &missing_path);
  assert!(err.to_string().contains(&missing_path.to_string()), "display `{err}` should contain path `{missing_path}`");

  // Stopped actor
  let dead = spec.system_mut().actor_of_named(echo_actor_props(), "doomed").expect("spawn doomed");
  let sender = spec.system().dead_letters();
  spec.test_kit_mut().watch(&dead);
  dead.tell(PoisonPill, sender);
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead);

  let started = Instant::now();
  let stopped_err = spec
    .system()
    .actor_selection(&dead.path())
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(2))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
    .expect_err("stopped actor must fail with ActorNotFound");
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_millis(500)),
    "should fail immediately, took {:?}",
    started.elapsed()
  );
  assert_eq!(stopped_err.not_found().expect("an ActorNotFound").path(), &dead.path());
}

#[test]
fn r6_resolve_one_wildcard_multiple_matches_returns_first_actor() {
  let mut system = new_system("ResolveOneWildcardMultiSpec");
  attach_wait_driver(&system);

  let parent = system.actor_of_named(Props::new(|| ParentActor), "parent").expect("spawn parent");
  let c1 = parent
    .ask(SpawnChild(String::from("c1")))
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<ActorRef>()
    .expect("c1 ref")
    .clone();
  let c2 = parent
    .ask(SpawnChild(String::from("c2")))
    .await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .downcast_ref::<ActorRef>()
    .expect("c2 ref")
    .clone();

  let wildcard = parent.path().with_child("*");
  let resolved = system
    .actor_selection(&wildcard)
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("wildcard matching multiple children should resolve to one of them");
  assert!(resolved == c1 || resolved == c2, "resolved {resolved} should be either {c1} or {c2}");
}

#[test]
fn r7_resolve_one_wildcard_zero_matches_before_and_after_fanout() {
  let mut system = new_system("ResolveOneWildcardZeroSpec");
  attach_wait_driver(&system);

  let parent = system.actor_of_named(Props::new(|| ParentActor), "parent").expect("spawn parent");
  let _b1 =
    parent.ask(SpawnChild(String::from("b1"))).await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  let _b2 =
    parent.ask(SpawnChild(String::from("b2"))).await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));

  // Before fan-out: zero matches sends ActorIdentity(_, None) immediately
  let no_match = parent.path().with_child("no_match*");
  let started = Instant::now();
  let err = system
    .actor_selection(&no_match)
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(2))))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
    .expect_err("unmatched wildcard before fan-out must fail with ActorNotFound");
  assert!(
    started.elapsed() < TestTimeFactor::from_env().dilated(Duration::from_millis(500)),
    "should fail immediately, took {:?}",
    started.elapsed()
  );
  assert_eq!(err.not_found().expect("an ActorNotFound").path(), &no_match);

  // After fan-out: wildcard_fan_out == true suppresses emptyRef, so timeout yields ActorNotFound
  let after_fanout = parent.path().with_child("*").with_child("missing");
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  let started = Instant::now();
  let err = system
    .actor_selection(&after_fanout)
    .resolve_one(Timeout::new(timeout))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(250)))
    .expect_err("unmatched path after wildcard fan-out must fail with ActorNotFound");
  assert!(started.elapsed() >= timeout, "elapsed {:?} should be at least {:?}", started.elapsed(), timeout);
  assert_eq!(err.not_found().expect("an ActorNotFound").path(), &after_fanout);
}

#[test]
fn r8_resolve_one_zero_timeout_returns_actor_not_found() {
  let mut system = new_system("ResolveOneZeroTimeoutSpec");
  attach_wait_driver(&system);
  let echo = system.actor_of_named(echo_actor_props(), "echo").expect("spawn echo");
  let selection = system.actor_selection(&echo.path());

  let err = selection
    .resolve_one(Timeout::new(Duration::ZERO))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(100)))
    .expect_err("zero timeout must fail with ActorNotFound");
  assert_eq!(err.not_found().expect("an ActorNotFound").path(), &echo.path());
}

// Pekko's `AskableActorSelection.internalAsk` builds a `PromiseActorRef`,
// whose `scheduleOnce` on the stopped scheduler of a terminated system throws
// `IllegalStateException("cannot enqueue after timer shutdown")` before the
// question is sent (`pattern/AskSupport.scala` L455-464, L728;
// `LightArrayRevolverScheduler.scala` L180-186, L225-238). The port returns
// that exception as `ScheduleError::SchedulerShutDown`, as its scheduler does,
// so the ask fails with it at once and sends nothing (#1646). `resolveOne` asks
// the same way and throws the same exception (`actor/ActorSelection.scala`
// L75-83); the port returns it as `ResolveOneError::Refused` (#1799).
#[test]
fn r9_selection_ask_and_resolve_one_after_system_termination_fail_at_once_as_the_scheduler_has_shut_down() {
  let mut system = new_system("SelectionAfterTermSpec");
  attach_wait_driver(&system);
  let echo = system.actor_of_named(echo_actor_props(), "echo").expect("spawn echo");
  let selection = system.actor_selection(&echo.path());

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("system should terminate");

  let ask =
    selection.ask_with_timeout("ping", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(60))));
  assert!(ask.is_completed(), "the ask fails before it returns");
  match ask.try_await_result(Duration::ZERO) {
    | Err(AskError::Failed(cause)) => assert_eq!(
      cause.downcast_ref::<ScheduleError>(),
      Some(&ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into())),
    ),
    | other => panic!("expected the refusal of a stopped scheduler, got {other:?}"),
  }

  let resolve = selection.resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(60))));
  assert!(resolve.is_completed(), "the resolve fails before it returns");
  assert_eq!(
    resolve.try_await_result(Duration::ZERO),
    Err(ResolveOneError::Refused(ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into()))),
    "resolveOne on a terminated system fails as its scheduler has shut down, not as ActorNotFound (#1799)"
  );
}

// Pekko's `AskableActorRef.internalAsk` looks at the recipient first: an
// actor of a terminated system has been terminated, so the ask fails at once
// with `AskTimeoutException` and never reaches the scheduler
// (`pattern/AskSupport.scala` L371-379, #1646).
#[test]
fn actor_ref_ask_after_system_termination_fails_at_once_as_recipient_terminated() {
  let mut system = new_system("ActorRefAfterTermSpec");
  attach_wait_driver(&system);
  let echo = system.actor_of_named(echo_actor_props(), "echo").expect("spawn echo");

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("system should terminate");

  let ask = echo.ask_with_timeout("ping", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(60))));
  assert!(ask.is_completed(), "the ask fails before it returns");
  match ask.try_await_result(Duration::ZERO) {
    | Err(AskError::AskTimedOut(cause)) => assert_eq!(
      cause.message(),
      format!("Recipient [{echo}] had already been terminated. Message of type [{}].", type_name::<&str>()),
    ),
    | other => panic!("expected the AskTimeoutException of a terminated recipient, got {other:?}"),
  }
}

struct FixedClock(Duration);

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    self.0
  }
}

#[test]
fn selection_ask_keeps_each_reply_address_across_actor_clock_advance() {
  let clock = Arc::new(std::sync::atomic::AtomicU64::new(10));
  struct AtomicSecondsClock(Arc<std::sync::atomic::AtomicU64>);
  impl Clock for AtomicSecondsClock {
    fn monotonic(&self) -> Duration {
      Duration::from_secs(self.0.load(std::sync::atomic::Ordering::SeqCst))
    }
  }
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(AtomicSecondsClock(Arc::clone(&clock)))));
  let mut system = ActorSystem::with_setup("SelectionAskClockAdvanceSpec", Arc::new(ChannelBoundary::new()), setup);
  let mut target = TestProbe::new(&mut system);
  let selection = system.actor_selection(&target.ref_handle().path());

  let timeout = Timeout::new(Duration::from_secs(60));
  let timed = selection.ask_with_timeout("timed", timeout);
  target.expect_msg(&"timed");
  let timed_replier = target.last_message().sender().clone();
  let untimed = selection.ask("untimed");
  target.expect_msg(&"untimed");
  let untimed_replier = target.last_message().sender().clone();
  assert_ne!(timed_replier, untimed_replier);

  clock.store(120, std::sync::atomic::Ordering::SeqCst);

  target.send(&untimed_replier, "untimed reply");
  assert_eq!(untimed.try_await_result(Duration::ZERO).expect("untimed reply"), "untimed reply");
  let wait = timed.try_await_result(Duration::ZERO);
  assert!(matches!(wait, Err(AskError::WaitTimedOut)), "the timed ask should still be pending, got {wait:?}");

  target.send(&timed_replier, "timed reply");
  assert_eq!(timed.try_await_result(Duration::ZERO).expect("timed reply"), "timed reply");
}

#[test]
fn resolve_one_completes_identify_queued_before_actor_clock_advance() {
  let clock = Arc::new(std::sync::atomic::AtomicU64::new(10));
  struct AtomicSecondsClock(Arc<std::sync::atomic::AtomicU64>);
  impl Clock for AtomicSecondsClock {
    fn monotonic(&self) -> Duration {
      Duration::from_secs(self.0.load(std::sync::atomic::Ordering::SeqCst))
    }
  }
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(AtomicSecondsClock(Arc::clone(&clock)))));
  let mut system = ActorSystem::with_setup("ResolveOneClockAdvanceSpec", Arc::new(ChannelBoundary::new()), setup);
  let target = system.actor_of_named(echo_actor_props(), "target").expect("spawn target");
  let path = target.path();
  let timeout = Timeout::new(Duration::from_secs(60));
  let pending = system.actor_selection(&path).resolve_one(timeout);

  clock.store(120, std::sync::atomic::Ordering::SeqCst);
  let error = pending.try_await_result(Duration::ZERO).expect_err("Identify is still queued");
  assert_eq!(error.not_found().expect("an ActorNotFound").path(), &path);
  assert!(!pending.is_completed());

  system.run_until_idle();
  assert_eq!(pending.try_await_result(Duration::ZERO), Ok(target));
}

/// Pekko answers the `Identify` of a selection that matches no actor on the
/// sender's thread (`ActorSelection.scala:232-235` hands it to `emptyRef`,
/// whose `specialHandle` replies `ActorIdentity(_, None)`,
/// `ActorRef.scala:676-681`), so `resolveOne` fails before its timeout with no
/// dispatcher involved (#1748).
#[test]
fn r5_resolve_one_fails_at_once_for_a_missing_path_on_an_undriven_thread_pool_system() {
  let mut system = pooled_system("ResolveOneMissingOnPoolSpec", Arc::new(ChannelBoundary::new()));
  let parent = system.actor_of_named(echo_actor_props(), "parent").expect("spawn parent");
  let probe = TestProbe::new(&mut system);
  let timeout = Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
  let prompt = TestTimeFactor::from_env().dilated(Duration::from_millis(500));

  for missing in [
    root_of(&system).with_child("user").with_child("missing"),
    parent.path().with_child("missing"),
    probe.ref_handle().path().with_child("missing"),
  ] {
    let started = Instant::now();
    let outcome = system.actor_selection(&missing).resolve_one(timeout).try_await_result(timeout.duration());
    let elapsed = started.elapsed();

    let error = outcome.expect_err("a missing path fails with ActorNotFound");
    assert_eq!(error.not_found().expect("an ActorNotFound").path(), &missing);
    assert!(elapsed < prompt, "resolving {missing} should fail at once, took {elapsed:?}");
  }
  drop(system.terminate_and_run());
}

/// Any other message for a path with no actor becomes a `DeadLetter`
/// addressed to the empty reference of that path, at the send
/// (`ActorRef.scala:666-672`, `:683-687`). It never waits at the boundary for
/// a drive (#2395).
#[test]
fn a_message_other_than_identify_for_a_missing_path_is_a_dead_letter_without_a_drive() {
  let boundary = Arc::new(ChannelBoundary::new());
  let mut system = pooled_system("SelectionMissingPathDeadLetterOnPoolSpec", Arc::clone(&boundary));
  let mut probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<DeadLetter>()));

  let missing = root_of(&system).with_child("user").with_child("missing");
  system.actor_selection(&missing).tell("ordinary", probe.ref_handle());
  assert!(!boundary.has_pending(), "the message for a missing path does not wait at the boundary");

  let letter: DeadLetter = probe.expect_msg_type();
  assert_eq!(letter.message().downcast_ref::<&str>(), Some(&"ordinary"));
  assert_eq!(letter.recipient().path(), missing);
  drop(system.terminate_and_run());
}
