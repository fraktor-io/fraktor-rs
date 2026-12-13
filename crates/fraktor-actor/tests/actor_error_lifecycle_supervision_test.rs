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

//! Regression tests proving all five classic `Actor` lifecycle hooks
//! (`pre_start`, `receive`, `pre_restart`, `post_restart`, `post_stop`) and
//! `change_behavior` converge `Err(ActorError)` and `std` `catch_unwind`
//! panics identically, and operate with full supervision when `catcher = None`
//! (`no_std` equivalent).

use std::{
  any::Any,
  error::Error as StdError,
  fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{EventSink, LogEvent, LogLevel},
    supervision::{ActorError, Directive, FailureCause, FailureKind, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::supervision::FailureCatcher;

#[derive(Debug, PartialEq, Eq)]
struct HookFailure {
  hook: &'static str,
  code: u32,
}

impl fmt::Display for HookFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{} failed ({})", self.hook, self.code)
  }
}

impl StdError for HookFailure {}

struct NoCatcherBoundary {
  inner: ChannelBoundary,
}

impl NoCatcherBoundary {
  fn new() -> Self {
    Self { inner: ChannelBoundary::new() }
  }
}

impl ShardBoundary for NoCatcherBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }
}

struct RecordingSink {
  errors: Arc<Mutex<Vec<(String, String)>>>,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().expect("errors lock").push((
        event.cause_name().unwrap_or("").to_string(),
        event.message().expect("the event carries a message").to_string(),
      ));
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

type ErrorLog = Arc<Mutex<Vec<(String, String)>>>;

fn new_system(no_catcher: bool) -> (ActorSystem, ErrorLog) {
  let errors = Arc::new(Mutex::new(Vec::new()));
  let system = if no_catcher {
    ActorSystem::new("no-catcher-sys", Arc::new(NoCatcherBoundary::new()))
  } else {
    ActorSystem::new("std-sys", Arc::new(ChannelBoundary::new()))
  };
  system.set_event_sink(Arc::new(RecordingSink { errors: Arc::clone(&errors) }));
  (system, errors)
}

#[derive(Clone, Copy)]
enum FailMode {
  ActorError,
  Panic,
}

struct SupervisorParent {
  child_props: Props,
  strategy: SupervisorStrategy,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for SupervisorParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(self.child_props.clone(), "child")?;
    *self.child_slot.lock().expect("child slot") = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

fn spawn_supervised(system: &mut ActorSystem, child_props: Props, strategy: SupervisorStrategy) -> ActorRef {
  let child_slot = Arc::new(Mutex::new(None));
  let slot_c = Arc::clone(&child_slot);
  let _parent = system.actor_of(Props::new(move || SupervisorParent {
    child_props: child_props.clone(),
    strategy: strategy.clone(),
    child_slot: Arc::clone(&slot_c),
  }));
  system.run_until_idle();
  let child = child_slot.lock().expect("child slot").clone().expect("child must be spawned");
  child
}

struct ReceiveHookActor {
  mode: FailMode,
  restarts: Arc<AtomicUsize>,
  pre_restart_causes: Arc<Mutex<Vec<String>>>,
  post_restart_causes: Arc<Mutex<Vec<String>>>,
  fail_pre_restart: bool,
  fail_post_restart: bool,
  fail_post_stop: bool,
}

impl Actor for ReceiveHookActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      match *cmd {
        | "fail" => match self.mode {
          | FailMode::ActorError => return Err(ActorError::from(HookFailure { hook: "receive", code: 1 })),
          | FailMode::Panic => panic!("receive failed (1)"),
        },
        | "become_fail" => {
          let mode = self.mode;
          context.change_behavior(move |_ctx, _msg| match mode {
            | FailMode::ActorError => Err(ActorError::from(HookFailure { hook: "become", code: 2 })),
            | FailMode::Panic => panic!("become failed (2)"),
          });
        },
        | _ => {},
      }
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.pre_restart_causes.lock().expect("pre lock").push(reason.message().unwrap_or("").to_string());
    if self.fail_pre_restart {
      match self.mode {
        | FailMode::ActorError => return Err(ActorError::from(HookFailure { hook: "pre_restart", code: 3 })),
        | FailMode::Panic => panic!("pre_restart failed (3)"),
      }
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    self.post_restart_causes.lock().expect("post lock").push(reason.message().unwrap_or("").to_string());
    if self.fail_post_restart {
      match self.mode {
        | FailMode::ActorError => return Err(ActorError::from(HookFailure { hook: "post_restart", code: 4 })),
        | FailMode::Panic => panic!("post_restart failed (4)"),
      }
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.fail_post_stop {
      match self.mode {
        | FailMode::ActorError => return Err(ActorError::from(HookFailure { hook: "post_stop", code: 5 })),
        | FailMode::Panic => panic!("post_stop failed (5)"),
      }
    }
    Ok(())
  }
}

struct PreStartFailActor {
  mode: FailMode,
}

impl Actor for PreStartFailActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    match self.mode {
      | FailMode::ActorError => Err(ActorError::from(HookFailure { hook: "pre_start", code: 10 })),
      | FailMode::Panic => panic!("pre_start failed (10)"),
    }
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn run_receive_and_restart_scenario(no_catcher: bool, mode: FailMode) {
  let (mut system, _errors) = new_system(no_catcher);
  let decided = Arc::new(Mutex::new(Vec::<(FailureKind, Option<String>, bool)>::new()));
  let decided_cb = Arc::clone(&decided);
  let restarts = Arc::new(AtomicUsize::new(0));
  let pre_causes = Arc::new(Mutex::new(Vec::new()));
  let post_causes = Arc::new(Mutex::new(Vec::new()));

  let strategy = SupervisorStrategy::one_for_one(5).with_decider(move |_child, cause| {
    let typed_hit = cause.is::<HookFailure>();
    decided_cb.lock().expect("decided lock").push((cause.kind(), cause.message().map(String::from), typed_hit));
    Directive::Restart
  });

  let restarts_c = Arc::clone(&restarts);
  let pre_c = Arc::clone(&pre_causes);
  let post_c = Arc::clone(&post_causes);
  let actor = spawn_supervised(
    &mut system,
    Props::new(move || ReceiveHookActor {
      mode,
      restarts: Arc::clone(&restarts_c),
      pre_restart_causes: Arc::clone(&pre_c),
      post_restart_causes: Arc::clone(&post_c),
      fail_pre_restart: false,
      fail_post_restart: false,
      fail_post_stop: false,
    }),
    strategy,
  );

  let dead = system.dead_letters();
  actor.tell("fail", dead.clone());
  system.run_until_idle();

  // Also test change_behavior returning Err(ActorError) / panicking.
  actor.tell("become_fail", dead.clone());
  actor.tell("trigger", dead);
  system.run_until_idle();

  assert_eq!(restarts.load(Ordering::SeqCst), 2);
  let seen = decided.lock().expect("decided lock");
  assert_eq!(seen.len(), 2);
  assert_eq!(seen[0].0, FailureKind::MessageHandling);
  assert_eq!(seen[0].1.as_deref(), Some("receive failed (1)"));
  assert_eq!(seen[1].0, FailureKind::MessageHandling);
  assert_eq!(seen[1].1.as_deref(), Some("become failed (2)"));
  if matches!(mode, FailMode::ActorError) {
    assert!(seen[0].2, "ActorError must preserve concrete TypeId in FailureCause");
    assert!(seen[1].2, "become ActorError must preserve concrete TypeId in FailureCause");
  }
  assert_eq!(pre_causes.lock().expect("pre").as_slice(), &["receive failed (1)", "become failed (2)"]);
  assert_eq!(post_causes.lock().expect("post").as_slice(), &["receive failed (1)", "become failed (2)"]);
}

#[test]
fn receive_and_become_converge_identically_for_actor_error_and_panic() {
  run_receive_and_restart_scenario(false, FailMode::ActorError);
  run_receive_and_restart_scenario(false, FailMode::Panic);
  run_receive_and_restart_scenario(true, FailMode::ActorError);
}

fn run_pre_start_scenario(no_catcher: bool, mode: FailMode) {
  let (mut system, _errors) = new_system(no_catcher);
  let decided = Arc::new(Mutex::new(Vec::<(FailureKind, Option<String>, bool)>::new()));
  let decided_cb = Arc::clone(&decided);

  let strategy = SupervisorStrategy::one_for_one(1).with_decider(move |_child, cause| {
    let inner_typed = cause.cause().is_some_and(FailureCause::is::<HookFailure>);
    let inner_msg = cause.cause().and_then(FailureCause::message).map(String::from);
    decided_cb.lock().expect("decided lock").push((cause.kind(), inner_msg, inner_typed));
    Directive::Stop
  });

  let _actor = spawn_supervised(&mut system, Props::new(move || PreStartFailActor { mode }), strategy);

  let seen = decided.lock().expect("decided lock");
  assert_eq!(seen.len(), 1);
  assert_eq!(seen[0].0, FailureKind::Initialization);
  assert_eq!(seen[0].1.as_deref(), Some("pre_start failed (10)"));
  if matches!(mode, FailMode::ActorError) {
    assert!(seen[0].2, "pre_start ActorError must preserve concrete TypeId in inner cause");
  }
}

#[test]
fn pre_start_converges_identically_for_actor_error_and_panic_including_no_std() {
  run_pre_start_scenario(false, FailMode::ActorError);
  run_pre_start_scenario(false, FailMode::Panic);
  run_pre_start_scenario(true, FailMode::ActorError);
}

fn run_pre_restart_post_restart_and_post_stop_scenario(no_catcher: bool, mode: FailMode) {
  let (mut system, errors) = new_system(no_catcher);
  let decided = Arc::new(Mutex::new(Vec::<(FailureKind, Option<String>, bool)>::new()));
  let decided_cb = Arc::clone(&decided);
  let restarts = Arc::new(AtomicUsize::new(0));
  let pre_causes = Arc::new(Mutex::new(Vec::new()));
  let post_causes = Arc::new(Mutex::new(Vec::new()));

  let strategy = SupervisorStrategy::one_for_one(5).with_decider(move |_child, cause| {
    let inner_typed = cause.cause().is_some_and(FailureCause::is::<HookFailure>);
    let inner_msg = cause.cause().and_then(FailureCause::message).map(String::from);
    decided_cb.lock().expect("decided lock").push((cause.kind(), inner_msg, inner_typed));
    match cause.kind() {
      | FailureKind::MessageHandling => Directive::Restart,
      | _ => Directive::Stop,
    }
  });

  let restarts_c = Arc::clone(&restarts);
  let pre_c = Arc::clone(&pre_causes);
  let post_c = Arc::clone(&post_causes);
  let actor = spawn_supervised(
    &mut system,
    Props::new(move || ReceiveHookActor {
      mode,
      restarts: Arc::clone(&restarts_c),
      pre_restart_causes: Arc::clone(&pre_c),
      post_restart_causes: Arc::clone(&post_c),
      fail_pre_restart: true,
      fail_post_restart: true,
      fail_post_stop: true,
    }),
    strategy,
  );

  actor.tell("fail", system.dead_letters());
  system.run_until_idle();

  // 1. receive failed -> Restart -> pre_restart failed (logged, restart continued)
  // 2. post_restart failed -> PostRestart -> Stop -> post_stop failed (logged)
  assert_eq!(restarts.load(Ordering::SeqCst), 1);
  let seen = decided.lock().expect("decided lock");
  assert_eq!(seen.len(), 2);
  assert_eq!(seen[0].0, FailureKind::MessageHandling);
  assert_eq!(seen[1].0, FailureKind::PostRestart);
  assert_eq!(seen[1].1.as_deref(), Some("post_restart failed (4)"));
  if matches!(mode, FailMode::ActorError) {
    assert!(seen[1].2, "post_restart ActorError must preserve concrete TypeId in inner cause");
  }

  let logged = errors.lock().expect("errors lock");
  assert!(
    logged.iter().any(|(_, msg)| msg.contains("pre_restart failed (3)")),
    "pre_restart failure must be published to EventStream: {logged:?}"
  );
  assert!(
    logged.iter().any(|(_, msg)| msg.contains("post_stop failed (5)")),
    "post_stop failure must be published to EventStream: {logged:?}"
  );
}

#[test]
fn pre_restart_post_restart_and_post_stop_converge_identically_including_no_std() {
  run_pre_restart_post_restart_and_post_stop_scenario(false, FailMode::ActorError);
  run_pre_restart_post_restart_and_post_stop_scenario(false, FailMode::Panic);
  run_pre_restart_post_restart_and_post_stop_scenario(true, FailMode::ActorError);
}
