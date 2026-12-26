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

use core::any::Any;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::support::IdleScheduler;
use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureKind, GuardianSupervisorStrategy, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "SupervisionResumeSpec";

fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

fn new_system() -> ActorSystem {
  let system =
    ActorSystem::with_failure_catcher(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  attach_wait_driver(&system);
  system
}

fn new_guardian_system<F>(create: F) -> ActorSystem
where
  F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
{
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(create));
  let system = ActorSystem::with_setup(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  attach_wait_driver(&system);
  system
}

#[derive(Default)]
struct LifecycleCounts {
  created: AtomicUsize,
  pre_restart: AtomicUsize,
  post_restart: AtomicUsize,
  post_stop: AtomicUsize,
}

impl LifecycleCounts {
  fn new() -> Arc<Self> {
    Arc::new(Self::default())
  }
}

struct SupervisorActor {
  strategy: SupervisorStrategy,
  created: u32,
}

impl Actor for SupervisorActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("the supervisor starts its child");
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

fn supervisor_props(strategy: SupervisorStrategy) -> Props {
  Props::new(move || SupervisorActor { strategy: strategy.clone(), created: 0 })
}

fn spawn_child(supervisor: &ActorRef, props: Props) -> ActorRef {
  supervisor
    .ask(props)
    .await_result(TestTimeFactor::from_env().dilated(default_timeout()))
    .downcast_ref::<ActorRef>()
    .cloned()
    .expect("the supervisor returns a child handle")
}

struct CounterWorker {
  value: usize,
  counts: Arc<LifecycleCounts>,
}

impl Actor for CounterWorker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      let child = context.actor_of(props.clone(), "grandchild").expect("the child starts its grandchild");
      context.sender().tell(child, context.self_ref());
      return Ok(());
    }
    let Some(command) = message.downcast_ref::<&'static str>().copied() else {
      return Ok(());
    };
    match command {
      | "inc" => {
        self.value += 1;
        context.sender().tell(self.value, context.self_ref());
      },
      | "get" => {
        context.sender().tell(self.value, context.self_ref());
      },
      | "fail" => panic!("transient resume failure"),
      | _ => {},
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.counts.pre_restart.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.counts.post_restart.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.counts.post_stop.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn counter_props(counts: &Arc<LifecycleCounts>) -> Props {
  let counts = Arc::clone(counts);
  Props::new(move || {
    counts.created.fetch_add(1, Ordering::SeqCst);
    CounterWorker { value: 0, counts: Arc::clone(&counts) }
  })
}

fn ask_usize(target: &ActorRef, command: &'static str) -> usize {
  target
    .ask(command)
    .await_result(TestTimeFactor::from_env().dilated(default_timeout()))
    .downcast_ref::<usize>()
    .copied()
    .expect("the counter actor answers with its value")
}

#[derive(Default)]
struct RecordingSink {
  events: Mutex<Vec<(LogLevel, String, String)>>,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn LogEvent) {
    self.events.lock().expect("the recording sink lock is not poisoned").push((
      event.level(),
      event.log_source().to_string(),
      event.message().expect("the event carries a message").to_string(),
    ));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A boundary that guards its clock. Once armed, after the system's own start
/// has read the clock for its uptime, a read panics and is counted.
struct GuardedClockBoundary {
  transport: ChannelBoundary,
  clock_reads: Arc<AtomicUsize>,
  armed: Arc<AtomicBool>,
}

impl ShardBoundary for GuardedClockBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    if !self.armed.load(Ordering::SeqCst) {
      return None;
    }
    self.clock_reads.fetch_add(1, Ordering::SeqCst);
    panic!("Directive::Resume must not read the monotonic clock");
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn close(&self) {
    self.transport.close();
  }
}

struct PingWorker;

impl Actor for PingWorker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
    };
    Ok(())
  }
}

struct FlakyPostRestartWorker {
  counts: Arc<LifecycleCounts>,
}

impl Actor for FlakyPostRestartWorker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("fail") => panic!("trigger restart"),
      | Some("ping") => context.sender().tell("pong", context.self_ref()),
      | _ => {},
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.counts.pre_restart.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let call = self.counts.post_restart.fetch_add(1, Ordering::SeqCst) + 1;
    assert!(call != 1, "first post_restart fails fatally");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.counts.post_stop.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn one_for_one_resume_keeps_state_skips_lifecycle_hooks_and_handles_following_messages() {
  let mut system = new_system();
  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Resume);
  let supervisor = system.actor_of(supervisor_props(strategy));
  let counts = LifecycleCounts::new();
  let child = spawn_child(&supervisor, counter_props(&counts));

  assert_eq!(ask_usize(&child, "inc"), 1);
  assert_eq!(ask_usize(&child, "inc"), 2);

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&child));
  assert_eq!(ask_usize(&child, "get"), 2);
  assert_eq!(ask_usize(&child, "inc"), 3);
  assert_eq!(counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(counts.pre_restart.load(Ordering::SeqCst), 0);
  assert_eq!(counts.post_restart.load(Ordering::SeqCst), 0);
  assert_eq!(counts.post_stop.load(Ordering::SeqCst), 0);

  system.terminate();
}

#[test]
fn all_for_one_resume_only_resumes_the_failed_child_without_affecting_siblings() {
  let mut system = new_system();
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded).with_decider(|_, _| Directive::Resume);
  let supervisor = system.actor_of(supervisor_props(strategy));
  let c1_counts = LifecycleCounts::new();
  let c2_counts = LifecycleCounts::new();
  let c1 = spawn_child(&supervisor, counter_props(&c1_counts));
  let c2 = spawn_child(&supervisor, counter_props(&c2_counts));

  assert_eq!(ask_usize(&c1, "inc"), 1);
  assert_eq!(ask_usize(&c1, "inc"), 2);
  assert_eq!(ask_usize(&c2, "inc"), 1);
  assert_eq!(ask_usize(&c2, "inc"), 2);
  assert_eq!(ask_usize(&c2, "inc"), 3);

  c1.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&c1));
  assert!(!system.is_actor_terminated(&c2));
  assert_eq!(ask_usize(&c1, "inc"), 3);
  assert_eq!(ask_usize(&c2, "inc"), 4);

  c1.tell("fail", system.dead_letters());
  system.run_until_idle();
  assert_eq!(ask_usize(&c1, "get"), 3);
  assert_eq!(ask_usize(&c2, "inc"), 5);

  assert_eq!(c1_counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(c1_counts.pre_restart.load(Ordering::SeqCst), 0);
  assert_eq!(c1_counts.post_restart.load(Ordering::SeqCst), 0);
  assert_eq!(c1_counts.post_stop.load(Ordering::SeqCst), 0);
  assert_eq!(c2_counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(c2_counts.pre_restart.load(Ordering::SeqCst), 0);
  assert_eq!(c2_counts.post_restart.load(Ordering::SeqCst), 0);
  assert_eq!(c2_counts.post_stop.load(Ordering::SeqCst), 0);

  system.terminate();
}

#[test]
fn user_guardian_resume_keeps_state_and_does_not_affect_top_level_siblings() {
  let mut all_for_one_system = new_guardian_system(|| {
    SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded).with_decider(|_, _| Directive::Resume)
  });
  let a_counts = LifecycleCounts::new();
  let b_counts = LifecycleCounts::new();
  let a = all_for_one_system.actor_of_named(counter_props(&a_counts), "top-a").expect("top-a starts");
  let b = all_for_one_system.actor_of_named(counter_props(&b_counts), "top-b").expect("top-b starts");

  assert_eq!(ask_usize(&a, "inc"), 1);
  assert_eq!(ask_usize(&b, "inc"), 1);
  assert_eq!(ask_usize(&b, "inc"), 2);

  a.tell("fail", all_for_one_system.dead_letters());
  all_for_one_system.run_until_idle();

  assert!(!all_for_one_system.is_actor_terminated(&a));
  assert!(!all_for_one_system.is_actor_terminated(&b));
  assert_eq!(ask_usize(&a, "inc"), 2);
  assert_eq!(ask_usize(&b, "inc"), 3);
  assert_eq!(a_counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(a_counts.pre_restart.load(Ordering::SeqCst), 0);
  assert_eq!(a_counts.post_restart.load(Ordering::SeqCst), 0);
  assert_eq!(b_counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(b_counts.pre_restart.load(Ordering::SeqCst), 0);
  assert_eq!(b_counts.post_restart.load(Ordering::SeqCst), 0);
  all_for_one_system.terminate();

  let mut one_for_one_system =
    new_guardian_system(|| SupervisorStrategy::one_for_one(0).with_decider(|_, _| Directive::Resume));
  let c_counts = LifecycleCounts::new();
  let c = one_for_one_system.actor_of_named(counter_props(&c_counts), "top-c").expect("top-c starts");
  assert_eq!(ask_usize(&c, "inc"), 1);

  c.tell("fail", one_for_one_system.dead_letters());
  one_for_one_system.run_until_idle();

  assert!(!one_for_one_system.is_actor_terminated(&c));
  assert_eq!(ask_usize(&c, "inc"), 2);
  assert_eq!(c_counts.created.load(Ordering::SeqCst), 1);
  one_for_one_system.terminate();
}

#[test]
fn resume_unblocks_recursively_suspended_grandchild() {
  let mut system = new_system();
  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Resume);
  let parent = system.actor_of(supervisor_props(strategy));
  let child_counts = LifecycleCounts::new();
  let grandchild_counts = LifecycleCounts::new();
  let child = spawn_child(&parent, counter_props(&child_counts));
  let grandchild = spawn_child(&child, counter_props(&grandchild_counts));

  assert_eq!(ask_usize(&child, "inc"), 1);
  assert_eq!(ask_usize(&grandchild, "inc"), 1);

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&child));
  assert!(!system.is_actor_terminated(&grandchild));
  assert_eq!(ask_usize(&grandchild, "inc"), 2);
  assert_eq!(ask_usize(&child, "get"), 1);
  assert_eq!(child_counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(grandchild_counts.created.load(Ordering::SeqCst), 1);
  assert_eq!(grandchild_counts.pre_restart.load(Ordering::SeqCst), 0);
  assert_eq!(grandchild_counts.post_restart.load(Ordering::SeqCst), 0);

  system.terminate();
}

#[test]
fn resume_does_not_consume_restart_budget_or_read_clock() {
  let mut system = new_system();
  let zero_one_for_one = SupervisorStrategy::one_for_one(0).with_decider(|_, _| Directive::Resume);
  let sup_one = system.actor_of(supervisor_props(zero_one_for_one));
  let one_counts = LifecycleCounts::new();
  let child_one = spawn_child(&sup_one, counter_props(&one_counts));

  assert_eq!(ask_usize(&child_one, "inc"), 1);
  for _ in 0..3 {
    child_one.tell("fail", system.dead_letters());
    system.run_until_idle();
  }
  assert!(!system.is_actor_terminated(&child_one));
  assert_eq!(ask_usize(&child_one, "inc"), 2);

  let zero_all_for_one =
    SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded).with_decider(|_, _| Directive::Resume);
  let sup_all = system.actor_of(supervisor_props(zero_all_for_one));
  let all_counts = LifecycleCounts::new();
  let child_all = spawn_child(&sup_all, counter_props(&all_counts));

  assert_eq!(ask_usize(&child_all, "inc"), 1);
  for _ in 0..3 {
    child_all.tell("fail", system.dead_letters());
    system.run_until_idle();
  }
  assert!(!system.is_actor_terminated(&child_all));
  assert_eq!(ask_usize(&child_all, "inc"), 2);

  let failure_step = Arc::new(AtomicUsize::new(0));
  let failure_step_decider = Arc::clone(&failure_step);
  let mixed_strategy = SupervisorStrategy::one_for_one(1).with_decider(move |_, _| {
    let step = failure_step_decider.fetch_add(1, Ordering::SeqCst);
    if step == 0 {
      Directive::Resume
    } else {
      Directive::Restart
    }
  });
  let sup_mixed = system.actor_of(supervisor_props(mixed_strategy));
  let mixed_counts = LifecycleCounts::new();
  let child_mixed = spawn_child(&sup_mixed, counter_props(&mixed_counts));

  assert_eq!(ask_usize(&child_mixed, "inc"), 1);

  child_mixed.tell("fail", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&child_mixed));
  assert_eq!(mixed_counts.post_restart.load(Ordering::SeqCst), 0);
  assert_eq!(ask_usize(&child_mixed, "get"), 1);

  child_mixed.tell("fail", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&child_mixed));
  assert_eq!(mixed_counts.post_restart.load(Ordering::SeqCst), 1);
  assert_eq!(ask_usize(&child_mixed, "get"), 0);

  child_mixed.tell("fail", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&child_mixed));
  assert_eq!(mixed_counts.post_stop.load(Ordering::SeqCst), 1);

  system.terminate();

  let clock_reads = Arc::new(AtomicUsize::new(0));
  let armed = Arc::new(AtomicBool::new(false));
  let boundary = Arc::new(GuardedClockBoundary {
    transport: ChannelBoundary::new(),
    clock_reads: Arc::clone(&clock_reads),
    armed: Arc::clone(&armed),
  });
  let mut guarded_system = ActorSystem::with_setup_and_failure_catcher(
    SPEC_SYSTEM_NAME,
    boundary,
    IdleScheduler::setup(),
    Arc::new(UnwindCatcher),
  );
  armed.store(true, Ordering::SeqCst);
  attach_wait_driver(&guarded_system);

  let windowed =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(0), RestartWindow::Within(Duration::from_secs(1)))
      .with_decider(|_, _| Directive::Resume);
  let sup_windowed = guarded_system.actor_of(supervisor_props(windowed));
  let windowed_counts = LifecycleCounts::new();
  let child_windowed = spawn_child(&sup_windowed, counter_props(&windowed_counts));

  assert_eq!(ask_usize(&child_windowed, "inc"), 1);
  child_windowed.tell("fail", guarded_system.dead_letters());
  guarded_system.run_until_idle();
  child_windowed.tell("fail", guarded_system.dead_letters());
  guarded_system.run_until_idle();

  assert_eq!(clock_reads.load(Ordering::SeqCst), 0);
  assert!(!guarded_system.is_actor_terminated(&child_windowed));
  assert_eq!(ask_usize(&child_windowed, "inc"), 2);
  // Only the part between the start and the end must not read the clock.
  armed.store(false, Ordering::SeqCst);
  guarded_system.terminate();
}

#[test]
fn resume_publishes_warning_log_and_no_error_log() {
  let mut system = new_system();
  let sink = Arc::new(RecordingSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);

  let strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Resume);
  let supervisor = system.actor_of(supervisor_props(strategy));
  let counts = LifecycleCounts::new();
  let child = spawn_child(&supervisor, counter_props(&counts));
  let child_path = child.path().to_string();

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  let recorded = sink.events.lock().expect("the recording sink lock is not poisoned");
  let warnings: Vec<_> = recorded.iter().filter(|(level, _, _)| *level == LogLevel::Warning).collect();
  let errors: Vec<_> = recorded.iter().filter(|(level, _, _)| *level == LogLevel::Error).collect();
  assert_eq!(warnings.len(), 1, "expected one Warning log, got: {recorded:?}");
  assert_eq!(warnings[0].1, child_path);
  assert!(warnings[0].2.contains("transient resume failure"), "unexpected warning message: {:?}", warnings[0]);
  assert_eq!(errors.len(), 0, "Resume must not publish Error logs, got: {errors:?}");
  drop(recorded);
  system.terminate();

  let mut guardian_system =
    new_guardian_system(|| SupervisorStrategy::one_for_one(1).with_decider(|_, _| Directive::Resume));
  let guardian_sink = Arc::new(RecordingSink::default());
  guardian_system.set_event_sink(Arc::clone(&guardian_sink) as Arc<dyn EventSink>);

  let top_counts = LifecycleCounts::new();
  let top = guardian_system.actor_of_named(counter_props(&top_counts), "logged-top").expect("logged-top starts");
  let top_path = top.path().to_string();

  top.tell("fail", guardian_system.dead_letters());
  guardian_system.run_until_idle();

  let recorded = guardian_sink.events.lock().expect("the guardian sink lock is not poisoned");
  let warnings: Vec<_> = recorded.iter().filter(|(level, _, _)| *level == LogLevel::Warning).collect();
  let errors: Vec<_> = recorded.iter().filter(|(level, _, _)| *level == LogLevel::Error).collect();
  assert_eq!(warnings.len(), 1, "expected one Warning log on guardian path, got: {recorded:?}");
  assert_eq!(warnings[0].1, top_path);
  assert!(warnings[0].2.contains("transient resume failure"), "unexpected guardian warning: {:?}", warnings[0]);
  assert_eq!(errors.len(), 0, "guardian Resume must not publish Error logs, got: {errors:?}");
  drop(recorded);
  guardian_system.terminate();
}

#[test]
fn resume_falls_back_on_initialization_and_post_restart_failures() {
  let mut system = new_system();

  let init_attempts = Arc::new(AtomicUsize::new(0));
  let init_attempts_factory = Arc::clone(&init_attempts);
  let init_strategy = SupervisorStrategy::one_for_one(1).with_decider(|_, cause| match cause.kind() {
    | FailureKind::Initialization => Directive::Resume,
    | _ => Directive::Stop,
  });
  let init_supervisor = system.actor_of(supervisor_props(init_strategy));
  let init_child = spawn_child(
    &init_supervisor,
    Props::new(move || {
      let attempt = init_attempts_factory.fetch_add(1, Ordering::SeqCst) + 1;
      assert!(attempt != 1, "first initialization fails");
      PingWorker
    }),
  );
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&init_child));
  assert_eq!(init_attempts.load(Ordering::SeqCst), 2);
  let init_reply = init_child.ask("ping").await_result(TestTimeFactor::from_env().dilated(default_timeout()));
  assert_eq!(init_reply.downcast_ref::<&'static str>().copied(), Some("pong"));

  let post_counts = LifecycleCounts::new();
  let post_counts_factory = Arc::clone(&post_counts);
  let post_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, cause| match cause.kind() {
    | FailureKind::MessageHandling => Directive::Restart,
    | FailureKind::PostRestart => Directive::Resume,
    | _ => Directive::Stop,
  });
  let post_supervisor = system.actor_of(supervisor_props(post_strategy));
  let post_child = spawn_child(
    &post_supervisor,
    Props::new(move || {
      post_counts_factory.created.fetch_add(1, Ordering::SeqCst);
      FlakyPostRestartWorker { counts: Arc::clone(&post_counts_factory) }
    }),
  );
  system.run_until_idle();

  post_child.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&post_child));
  assert_eq!(post_counts.created.load(Ordering::SeqCst), 3);
  assert_eq!(post_counts.pre_restart.load(Ordering::SeqCst), 1);
  assert_eq!(post_counts.post_restart.load(Ordering::SeqCst), 2);
  assert_eq!(post_counts.post_stop.load(Ordering::SeqCst), 0);
  let post_reply = post_child.ask("ping").await_result(TestTimeFactor::from_env().dilated(default_timeout()));
  assert_eq!(post_reply.downcast_ref::<&'static str>().copied(), Some("pong"));

  system.terminate();
}

type StreamErrors = Arc<Mutex<Vec<(Option<String>, String, i32, String)>>>;

fn subscribe_stream_errors(system: &mut ActorSystem) -> StreamErrors {
  let recorded: StreamErrors = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&recorded);
  let listener = system.function_ref("error-stream-recorder", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().expect("error recorder lock").push((
        error.cause_name().map(String::from),
        error.log_source().to_string(),
        error.log_class(),
        error.message().expect("the event carries a message").to_string(),
      ));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  recorded
}

#[test]
fn recreate_on_failed_start_publishes_changing_recreate_into_create_error() {
  let mut system = new_system();
  let errors = subscribe_stream_errors(&mut system);

  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_factory = Arc::clone(&attempts);
  let strategy = SupervisorStrategy::one_for_one(2).with_decider(|_, cause| match cause.kind() {
    | FailureKind::Initialization => Directive::Restart,
    | _ => Directive::Stop,
  });
  let supervisor = system.actor_of(supervisor_props(strategy));
  let child = spawn_child(
    &supervisor,
    Props::new(move || {
      let attempt = attempts_factory.fetch_add(1, Ordering::SeqCst) + 1;
      assert!(attempt != 1, "boom in init for recreate");
      PingWorker
    }),
  );
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2);
  let child_path = child.path().to_string();
  let recorded = errors.lock().expect("error recorder lock");
  let conversions: Vec<_> =
    recorded.iter().filter(|(_, _, _, message)| message.starts_with("changing Recreate into Create")).collect();
  assert_eq!(conversions.len(), 1, "expected one Recreate->Create Error event, got: {recorded:?}");
  assert_eq!(conversions[0].0, None);
  assert_eq!(conversions[0].1, child_path);
  assert_eq!(conversions[0].2, 3);
  assert_eq!(
    conversions[0].3,
    format!(
      "changing Recreate into Create after ActorInitializationException: {child_path}: exception during creation, root \
       cause message: [boom in init for recreate]"
    )
  );
  drop(recorded);

  system.terminate();
}

#[test]
fn resume_on_failed_start_publishes_changing_resume_into_create_error() {
  let mut system = new_system();
  let errors = subscribe_stream_errors(&mut system);

  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_factory = Arc::clone(&attempts);
  let strategy = SupervisorStrategy::one_for_one(2).with_decider(|_, cause| match cause.kind() {
    | FailureKind::Initialization => Directive::Resume,
    | _ => Directive::Stop,
  });
  let supervisor = system.actor_of(supervisor_props(strategy));
  let child = spawn_child(
    &supervisor,
    Props::new(move || {
      let attempt = attempts_factory.fetch_add(1, Ordering::SeqCst) + 1;
      assert!(attempt != 1, "boom in init for resume");
      PingWorker
    }),
  );
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::SeqCst), 2);
  let child_path = child.path().to_string();
  let recorded = errors.lock().expect("error recorder lock");
  let conversions: Vec<_> =
    recorded.iter().filter(|(_, _, _, message)| message.starts_with("changing Resume into Create")).collect();
  assert_eq!(conversions.len(), 1, "expected one Resume->Create Error event, got: {recorded:?}");
  assert_eq!(conversions[0].0, None);
  assert_eq!(conversions[0].1, child_path);
  assert_eq!(conversions[0].2, 3);
  assert_eq!(
    conversions[0].3,
    format!(
      "changing Resume into Create after ActorInitializationException: {child_path}: exception during creation, root \
       cause message: [boom in init for resume]"
    )
  );
  drop(recorded);

  system.terminate();
}

struct SpawnAndPanicParent {
  child_props: Props,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for SpawnAndPanicParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"spawn-and-panic") {
      let child = context.actor_of(self.child_props.clone(), "unstarted").expect("spawn child");
      *self.child_slot.lock().expect("child slot lock") = Some(child);
      panic!("parent fails before child finishes creation");
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(2).with_decider(|_, _| Directive::Stop)
  }
}

#[test]
fn causeless_resume_on_failed_start_publishes_changing_resume_into_create_after_null() {
  let mut system = new_system();
  let errors = subscribe_stream_errors(&mut system);

  let grandparent =
    system.actor_of(supervisor_props(SupervisorStrategy::one_for_one(2).with_decider(|_, _| Directive::Resume)));
  let attempts = Arc::new(AtomicUsize::new(0));
  let attempts_factory = Arc::clone(&attempts);
  let child_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let child_slot_actor = Arc::clone(&child_slot);
  let child_props = Props::new(move || {
    let attempt = attempts_factory.fetch_add(1, Ordering::SeqCst) + 1;
    assert!(attempt != 1, "child init fails before parent resume propagates");
    PingWorker
  });
  let parent = spawn_child(
    &grandparent,
    Props::new(move || SpawnAndPanicParent {
      child_props: child_props.clone(),
      child_slot: Arc::clone(&child_slot_actor),
    }),
  );

  parent.tell("spawn-and-panic", system.dead_letters());
  system.run_until_idle();

  let child = child_slot.lock().expect("child slot lock").clone().expect("parent spawned child");
  let child_path = child.path().to_string();
  let recorded = errors.lock().expect("error recorder lock");
  let conversions: Vec<_> =
    recorded.iter().filter(|(_, _, _, message)| message == "changing Resume into Create after null").collect();
  assert_eq!(conversions.len(), 1, "expected one causeless Resume->Create Error event, got: {recorded:?}");
  assert_eq!(conversions[0].0, None);
  assert_eq!(conversions[0].1, child_path);
  assert_eq!(conversions[0].2, 3);
  drop(recorded);

  system.terminate();
}

#[test]
fn recreate_and_resume_on_started_actor_do_not_publish_changing_into_create_error() {
  let mut system = new_system();
  let errors = subscribe_stream_errors(&mut system);

  let restart_sup =
    system.actor_of(supervisor_props(SupervisorStrategy::one_for_one(2).with_decider(|_, _| Directive::Restart)));
  let restart_counts = LifecycleCounts::new();
  let restart_child = spawn_child(&restart_sup, counter_props(&restart_counts));
  restart_child.tell("fail", system.dead_letters());
  system.run_until_idle();

  let resume_sup =
    system.actor_of(supervisor_props(SupervisorStrategy::one_for_one(2).with_decider(|_, _| Directive::Resume)));
  let resume_counts = LifecycleCounts::new();
  let resume_child = spawn_child(&resume_sup, counter_props(&resume_counts));
  resume_child.tell("fail", system.dead_letters());
  system.run_until_idle();

  let recorded = errors.lock().expect("error recorder lock");
  let conversions: Vec<_> = recorded
    .iter()
    .filter(|(_, _, _, message)| {
      message.starts_with("changing Recreate into Create") || message.starts_with("changing Resume into Create")
    })
    .collect();
  assert_eq!(
    conversions.len(),
    0,
    "started actors must not publish changing Recreate/Resume into Create errors, got: {conversions:?}"
  );
  drop(recorded);

  system.terminate();
}
