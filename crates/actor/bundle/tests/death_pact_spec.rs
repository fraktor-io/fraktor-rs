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

// RED regression tests R1-R7 for Issue #219:
// `Actor.unhandled` Terminated branch (`DeathPactException` and default `Stop`).
//
// Original (Pekko v2.0.0, SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   * `DeathPactException` and `Actor.unhandled`
//     (actor/src/main/scala/org/apache/pekko/actor/Actor.scala:282-284, 658-663)
//   * `SupervisorStrategy.defaultDecider` and `defaultStrategy`
//     (actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-232)
//   * `DeathWatchSpec` "fail a monitor which does not handle Terminated()"
//     (actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:215-245)

use core::fmt::{Debug, Display};
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{
  DeathPactException, Directive, FailureKind, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props, Terminated, UnhandledMessage};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use core::error;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "DeathPactSpec";
const DEATH_PACT_CAUSE: &str = "DeathPactException";
const ACTOR_KILLED_CAUSE: &str = "ActorKilledException";

fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

fn short_no_msg_timeout() -> Duration {
  Duration::from_millis(150)
}

#[derive(Clone, Debug)]
struct SeenError {
  cause_name: Option<String>,
  cause_message: Option<String>,
  message: String,
}

type SeenErrors = Arc<Mutex<Vec<SeenError>>>;
type SeenUnhandled = Arc<Mutex<Vec<UnhandledMessage>>>;

fn subscribe_errors(system: &mut ActorSystem) -> SeenErrors {
  let seen: SeenErrors = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("death-pact-errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push(SeenError {
        cause_name: error.cause_name().map(String::from),
        cause_message: error.cause_message().map(String::from),
        message: String::from(error.message().expect("the event carries a message")),
      });
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  seen
}

fn subscribe_unhandled(system: &mut ActorSystem) -> SeenUnhandled {
  let seen: SeenUnhandled = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("death-pact-unhandled", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      sink.lock().unwrap().push(unhandled.clone());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
  seen
}

/// Compile-time check for the public surface of `DeathPactException` without
/// calling its `pub(crate)` constructor.
fn _assert_death_pact_exception_public_api<E>(err: &E)
where
  E: Clone + PartialEq + Eq + Debug + Display + error::Error,
{
  let _ = err;
}

fn _assert_death_pact_exception_accessors(err: &DeathPactException) {
  _assert_death_pact_exception_public_api(err);
  let _dead: &ActorRef = err.dead();
  let _message: &str = err.message();
}

struct Supervisor {
  strategy: SupervisorStrategy,
  created: usize,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("supervisor starts child");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

fn start_supervisor(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> ActorRef {
  spec.system_mut().actor_of(Props::new(move || Supervisor { strategy: strategy.clone(), created: 0 }))
}

fn start_child(spec: &mut FraktorSpec, supervisor: &ActorRef, props: Props) -> ActorRef {
  supervisor.tell(props, spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<ActorRef>()
}

#[derive(Clone)]
struct WatchTarget(ActorRef);

#[derive(Clone, Debug, PartialEq, Eq)]
struct CustomNotice;

/// Watcher that forwards `Terminated` (as `Message`) directly to `context.unhandled`.
struct UnhandledMonitor;

impl Actor for UnhandledMonitor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      context.watch(target)?;
      context.sender().tell("watched", context.self_ref());
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

/// Watcher that downcasts `Terminated` and passes the concrete `Terminated` value
/// to `context.unhandled`.
struct ConcreteTerminatedUnhandledMonitor;

impl Actor for ConcreteTerminatedUnhandledMonitor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      context.watch(target)?;
      context.sender().tell("watched", context.self_ref());
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      context.unhandled(terminated.clone());
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

/// Watcher that attempts side effects right after `context.unhandled(terminated)`.
struct TrailingEffectMonitor {
  probe_ref: ActorRef,
  ran_after_unhandled: Arc<AtomicBool>,
}

impl Actor for TrailingEffectMonitor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      context.watch(target)?;
      context.sender().tell("watched", context.self_ref());
      return Ok(());
    }
    context.unhandled(message);
    self.ran_after_unhandled.store(true, Ordering::SeqCst);
    context.tell(&self.probe_ref, "after-unhandled");
    Ok(())
  }
}

/// Watcher that registers `watch_with` with a custom non-`Terminated` message
/// and passes it to `context.unhandled`.
struct WatchWithCustomMonitor;

impl Actor for WatchWithCustomMonitor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      context.watch_with(target, CustomNotice)?;
      context.sender().tell("watched", context.self_ref());
      return Ok(());
    }
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }
}

/// Watcher that records `pre_restart` / `post_restart` invocations.
struct RestartCountingMonitor {
  pre_restarts: Arc<AtomicUsize>,
  post_restarts: Arc<AtomicUsize>,
}

impl Actor for RestartCountingMonitor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(WatchTarget(target)) = message.downcast_ref::<WatchTarget>() {
      context.watch(target)?;
      context.sender().tell("watched", context.self_ref());
      return Ok(());
    }
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
      return Ok(());
    }
    context.unhandled(message);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.pre_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.post_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn r2_unhandled_terminated_raises_death_pact_and_stops_monitor_in_order() {
  let _ = _assert_death_pact_exception_accessors as fn(&DeathPactException);
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen_errors = subscribe_errors(spec.system_mut());
  let seen_unhandled = subscribe_unhandled(spec.system_mut());

  let events: Arc<Mutex<Vec<(ActorRef, FailureKind)>>> = Arc::new(Mutex::new(Vec::new()));
  let events_for_decider = Arc::clone(&events);
  let strategy = SupervisorStrategy::one_for_one(10).with_decider(move |child, cause| {
    events_for_decider.lock().unwrap().push((child.clone(), cause.kind()));
    SupervisorStrategy::default_decider(child, cause)
  });

  let parent = start_supervisor(&mut spec, strategy);
  let failed = start_child(&mut spec, &parent, Props::empty());
  let brother = start_child(&mut spec, &parent, Props::new(|| UnhandledMonitor));

  brother.tell(WatchTarget(failed.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");

  let mut probe = TestProbe::new(spec.system_mut());
  probe.watch(&brother);

  let expected_text = format!("Monitored actor [{failed}] terminated");
  let sender = spec.test_actor();
  spec.filter_events(
    &[
      EventFilter::typed(ACTOR_KILLED_CAUSE).with_occurrences(1),
      EventFilter::typed(DEATH_PACT_CAUSE).with_message(&expected_text).with_occurrences(1),
    ],
    |spec| {
      failed.tell(Kill, sender.clone());
      spec.system_mut().run_until_idle();
    },
  );

  let terminated = probe.expect_msg_terminated_within(default_timeout());
  assert_eq!(terminated.target(), &brother);

  let recorded = events.lock().unwrap();
  assert_eq!(
    recorded.as_slice(),
    &[(failed.clone(), FailureKind::Killed), (brother.clone(), FailureKind::DeathPact)],
    "expected Failed(failed, Killed) followed by Failed(brother, DeathPact)"
  );

  let death_pact_errors: Vec<SeenError> = seen_errors
    .lock()
    .unwrap()
    .iter()
    .filter(|err| err.cause_name.as_deref() == Some(DEATH_PACT_CAUSE))
    .cloned()
    .collect();
  assert_eq!(death_pact_errors.len(), 1, "expected exactly one DeathPactException Error event");
  let dp = &death_pact_errors[0];
  assert!(
    dp.message.contains(&expected_text) || dp.cause_message.as_deref() == Some(expected_text.as_str()),
    "expected DeathPactException message `{expected_text}`, got {dp:?}"
  );

  let unhandled = seen_unhandled.lock().unwrap();
  assert!(
    unhandled.is_empty(),
    "Terminated must not be published as UnhandledMessage, got {} event(s)",
    unhandled.len()
  );
}

#[test]
fn r3_unhandled_terminated_unwinds_and_skips_trailing_code() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let ran_after_unhandled = Arc::new(AtomicBool::new(false));
  let ran_flag = Arc::clone(&ran_after_unhandled);
  let probe_ref = probe.ref_handle();

  let target = spec.system_mut().actor_of(Props::empty());
  let monitor = spec.system_mut().actor_of(Props::new(move || TrailingEffectMonitor {
    probe_ref: probe_ref.clone(),
    ran_after_unhandled: Arc::clone(&ran_flag),
  }));

  monitor.tell(WatchTarget(target.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");

  probe.watch(&monitor);
  let expected_text = format!("Monitored actor [{target}] terminated");
  spec.filter_events(
    &[EventFilter::typed(DEATH_PACT_CAUSE).with_message(&expected_text).with_occurrences(1)],
    |spec| {
      spec.system_mut().stop(&target);
      spec.system_mut().run_until_idle();
    },
  );

  let terminated = probe.expect_msg_terminated_within(default_timeout());
  assert_eq!(terminated.target(), &monitor);
  assert!(!ran_after_unhandled.load(Ordering::SeqCst), "code after context.unhandled(terminated) must not run");
  probe.expect_no_message(TestTimeFactor::from_env().dilated(short_no_msg_timeout()));
}

#[test]
fn r4_unhandled_terminated_works_for_both_concrete_terminated_and_message() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen_unhandled = subscribe_unhandled(spec.system_mut());
  let mut probe_concrete = TestProbe::new(spec.system_mut());
  let mut probe_message = TestProbe::new(spec.system_mut());

  let target = spec.system_mut().actor_of(Props::empty());
  let concrete_monitor = spec.system_mut().actor_of(Props::new(|| ConcreteTerminatedUnhandledMonitor));
  let message_monitor = spec.system_mut().actor_of(Props::new(|| UnhandledMonitor));

  concrete_monitor.tell(WatchTarget(target.clone()), spec.test_actor());
  message_monitor.tell(WatchTarget(target.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");
  spec.expect_msg_within(default_timeout(), &"watched");

  probe_concrete.watch(&concrete_monitor);
  probe_message.watch(&message_monitor);

  let expected_text = format!("Monitored actor [{target}] terminated");
  spec.filter_events(
    &[EventFilter::typed(DEATH_PACT_CAUSE).with_message(&expected_text).with_occurrences(2)],
    |spec| {
      spec.system_mut().stop(&target);
      spec.system_mut().run_until_idle();
    },
  );

  assert_eq!(probe_concrete.expect_msg_terminated_within(default_timeout()).target(), &concrete_monitor);
  assert_eq!(probe_message.expect_msg_terminated_within(default_timeout()).target(), &message_monitor);
  assert!(
    seen_unhandled.lock().unwrap().is_empty(),
    "neither concrete Terminated nor Message(Terminated) should publish UnhandledMessage"
  );
}

#[test]
fn r5_watch_with_custom_unhandled_publishes_unhandled_and_keeps_monitor_alive() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen_errors = subscribe_errors(spec.system_mut());
  let seen_unhandled = subscribe_unhandled(spec.system_mut());
  let mut probe = TestProbe::new(spec.system_mut());

  let target = spec.system_mut().actor_of(Props::empty());
  let monitor = spec.system_mut().actor_of(Props::new(|| WatchWithCustomMonitor));

  monitor.tell(WatchTarget(target.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");

  probe.watch(&monitor);

  spec.system_mut().stop(&target);
  spec.system_mut().run_until_idle();

  probe.expect_no_message(TestTimeFactor::from_env().dilated(short_no_msg_timeout()));

  monitor.tell("ping", spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"pong");

  let death_pact_count =
    seen_errors.lock().unwrap().iter().filter(|err| err.cause_name.as_deref() == Some(DEATH_PACT_CAUSE)).count();
  assert_eq!(death_pact_count, 0, "watch_with custom message must not trigger DeathPactException");

  let unhandled = seen_unhandled.lock().unwrap();
  assert_eq!(unhandled.len(), 1, "unhandled custom watch_with message must be published as UnhandledMessage");
  assert_eq!(unhandled[0].message().downcast_ref::<CustomNotice>(), Some(&CustomNotice));
}

#[test]
fn r6_custom_decider_restarts_death_pact_within_budget_then_stops() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let pre_restarts = Arc::new(AtomicUsize::new(0));
  let post_restarts = Arc::new(AtomicUsize::new(0));

  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|child, cause| match cause.kind() {
    | FailureKind::DeathPact => Directive::Restart,
    | _ => SupervisorStrategy::default_decider(child, cause),
  });

  let parent = start_supervisor(&mut spec, strategy);
  let pre_for_actor = Arc::clone(&pre_restarts);
  let post_for_actor = Arc::clone(&post_restarts);
  let monitor = start_child(
    &mut spec,
    &parent,
    Props::new(move || RestartCountingMonitor {
      pre_restarts: Arc::clone(&pre_for_actor),
      post_restarts: Arc::clone(&post_for_actor),
    }),
  );

  let mut probe = TestProbe::new(spec.system_mut());
  probe.watch(&monitor);

  // First DeathPact: within one_for_one(1) budget -> Restart.
  let target1 = spec.system_mut().actor_of(Props::empty());
  monitor.tell(WatchTarget(target1.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");

  let expected_text_1 = format!("Monitored actor [{target1}] terminated");
  spec.filter_events(
    &[EventFilter::typed(DEATH_PACT_CAUSE).with_message(&expected_text_1).with_occurrences(1)],
    |spec| {
      spec.system_mut().stop(&target1);
      spec.system_mut().run_until_idle();
    },
  );

  assert_eq!(pre_restarts.load(Ordering::SeqCst), 1, "first DeathPact should run pre_restart");
  assert_eq!(post_restarts.load(Ordering::SeqCst), 1, "first DeathPact should run post_restart");
  probe.expect_no_message(TestTimeFactor::from_env().dilated(short_no_msg_timeout()));

  monitor.tell("ping", spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"pong");

  // Second DeathPact: exceeds one_for_one(1) budget -> Stop.
  let target2 = spec.system_mut().actor_of(Props::empty());
  monitor.tell(WatchTarget(target2.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");

  let expected_text_2 = format!("Monitored actor [{target2}] terminated");
  spec.filter_events(
    &[EventFilter::typed(DEATH_PACT_CAUSE).with_message(&expected_text_2).with_occurrences(1)],
    |spec| {
      spec.system_mut().stop(&target2);
      spec.system_mut().run_until_idle();
    },
  );

  let terminated = probe.expect_msg_terminated_within(default_timeout());
  assert_eq!(terminated.target(), &monitor);
}

#[test]
fn r7_top_level_monitor_under_user_guardian_stops_on_unhandled_terminated() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());

  let target = spec.system_mut().actor_of(Props::empty());
  let monitor = spec.system_mut().actor_of(Props::new(|| UnhandledMonitor));

  monitor.tell(WatchTarget(target.clone()), spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_within(default_timeout(), &"watched");

  probe.watch(&monitor);

  let expected_text = format!("Monitored actor [{target}] terminated");
  spec.filter_events(
    &[EventFilter::typed(DEATH_PACT_CAUSE).with_message(&expected_text).with_occurrences(1)],
    |spec| {
      spec.system_mut().stop(&target);
      spec.system_mut().run_until_idle();
    },
  );

  let terminated = probe.expect_msg_terminated_within(default_timeout());
  assert_eq!(terminated.target(), &monitor);
}
