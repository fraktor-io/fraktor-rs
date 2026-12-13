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

//! Integration tests for `SupervisorStrategy::with_logging_enabled` (#479).

use core::any::Any;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, EventSink, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, GuardianSupervisorStrategy, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Log = Arc<Mutex<Vec<String>>>;

#[derive(Default)]
struct LogRecorder {
  sink_errors: Mutex<Vec<String>>,
  stream_errors: Mutex<Vec<String>>,
  sink_warnings: Mutex<Vec<String>>,
  stream_warnings: Mutex<Vec<String>>,
}

impl LogRecorder {
  fn sink_messages(&self) -> Vec<String> {
    self.sink_errors.lock().unwrap().clone()
  }

  fn stream_messages(&self) -> Vec<String> {
    self.stream_errors.lock().unwrap().clone()
  }
}

impl EventSink for LogRecorder {
  fn publish(&self, event: &dyn LogEvent) {
    match event.level() {
      | LogLevel::Error => {
        self.sink_errors.lock().unwrap().push(event.message().expect("the event carries a message").to_string())
      },
      | LogLevel::Warning => {
        self.sink_warnings.lock().unwrap().push(event.message().expect("the event carries a message").to_string())
      },
      | _ => {},
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

struct StreamLogCollector {
  recorder: Arc<LogRecorder>,
}

impl Actor for StreamLogCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(error) = message.downcast_ref::<LogError>() {
      self
        .recorder
        .stream_errors
        .lock()
        .unwrap()
        .push(error.message().expect("the event carries a message").to_string());
    } else if let Some(warning) = message.downcast_ref::<Warning>() {
      self
        .recorder
        .stream_warnings
        .lock()
        .unwrap()
        .push(warning.message().expect("the event carries a message").to_string());
    };
    Ok(())
  }
}

struct Supervisor {
  name: &'static str,
  strategy: SupervisorStrategy,
  log: Log,
}

impl Actor for Supervisor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:pre_restart", self.name));
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("{}:post_restart", self.name));
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct Worker {
  name: &'static str,
  log: Log,
}

impl Worker {
  fn record(&self, event: &str) {
    self.log.lock().unwrap().push(format!("{}:{event}", self.name));
  }
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      match text {
        | "die" => panic!("worker boom"),
        | "ping" => self.record("ping"),
        | _ => {},
      }
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.record("pre_restart");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.record("post_restart");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.record("post_stop");
    Ok(())
  }
}

fn new_log() -> Log {
  Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().unwrap().clone()
}

fn worker_props(name: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Worker { name, log: Arc::clone(&log) })
}

fn supervisor_props(name: &'static str, strategy: SupervisorStrategy, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || Supervisor { name, strategy: strategy.clone(), log: Arc::clone(&log) })
}

fn setup_system(name: &str, guardian: Option<SupervisorStrategy>) -> (ActorSystem, Arc<LogRecorder>) {
  let setup = match guardian {
    | Some(strategy) => ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(move || strategy.clone())),
    | None => ActorSystemSetup::empty(),
  };
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let recorder = Arc::new(LogRecorder::default());
  system.set_event_sink(Arc::clone(&recorder) as Arc<dyn EventSink>);
  let collector_recorder = Arc::clone(&recorder);
  let collector = system
    .actor_of_named(Props::new(move || StreamLogCollector { recorder: Arc::clone(&collector_recorder) }), "collector")
    .expect("collector starts");
  let stream = system.event_stream();
  stream.subscribe(Some(collector.clone()), EventClass::of::<LogError>());
  stream.subscribe(Some(collector), EventClass::of::<Warning>());
  system.run_until_idle();
  (system, recorder)
}

fn spawn_child_inheriting(system: &ActorSystem, parent: &ActorRef, props: Props, name: &str) -> ActorRef {
  system.downgrade().spawn_child(parent, props, Some(name), SupervisorStrategy::default_strategy())
}

// T1: handle_failed + Restart with logging_enabled = false suppresses Error logs while restarting the child.
#[test]
fn logging_disabled_one_for_one_restarts_child_without_publishing_error() {
  let (mut system, recorder) = setup_system("LoggingDisabledRestart", None);
  let log = new_log();
  let strategy = SupervisorStrategy::one_for_one(3).with_logging_enabled(false);
  let parent = system.actor_of_named(supervisor_props("parent", strategy.clone(), &log), "parent").expect("parent");
  let child = system.downgrade().spawn_child(&parent, worker_props("child", &log), Some("child"), strategy);
  system.run_until_idle();

  child.tell("die", system.dead_letters());
  child.tell("ping", system.dead_letters());
  system.run_until_idle();

  assert_eq!(entries(&log), ["child:pre_restart", "child:post_restart", "child:ping"]);
  assert!(!system.is_actor_terminated(&child));
  assert!(recorder.sink_messages().is_empty(), "sink received unexpected errors: {:?}", recorder.sink_messages());
  assert!(recorder.stream_messages().is_empty(), "stream received unexpected errors: {:?}", recorder.stream_messages());
}

// T2: handle_failed + Stop (stopping_strategy and retry-limit exhaustion) suppresses Error logs while stopping.
#[test]
fn logging_disabled_stop_stops_child_without_publishing_error() {
  let (mut system, recorder) = setup_system("LoggingDisabledStop", None);
  let log = new_log();
  let stopping = SupervisorStrategy::stopping_strategy().with_logging_enabled(false);
  let stop_parent =
    system.actor_of_named(supervisor_props("stop-parent", stopping.clone(), &log), "stop-parent").expect("stop-parent");
  let stopped_child =
    system.downgrade().spawn_child(&stop_parent, worker_props("stopped", &log), Some("stopped"), stopping);

  let limited = SupervisorStrategy::one_for_one(1).with_logging_enabled(false);
  let limit_parent =
    system.actor_of_named(supervisor_props("limit-parent", limited.clone(), &log), "limit-parent").expect("limit");
  let limited_child =
    system.downgrade().spawn_child(&limit_parent, worker_props("limited", &log), Some("limited"), limited);
  system.run_until_idle();

  stopped_child.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&stopped_child));

  limited_child.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&limited_child));

  limited_child.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&limited_child));

  assert_eq!(entries(&log), ["stopped:post_stop", "limited:pre_restart", "limited:post_restart", "limited:post_stop"]);
  assert!(recorder.sink_messages().is_empty(), "sink received unexpected errors: {:?}", recorder.sink_messages());
  assert!(recorder.stream_messages().is_empty(), "stream received unexpected errors: {:?}", recorder.stream_messages());
}

// T3: handle_failed + AllForOne with logging_enabled = false restarts then stops all siblings without Error logs.
#[test]
fn logging_disabled_all_for_one_restarts_then_stops_siblings_without_publishing_error() {
  let (mut system, recorder) = setup_system("LoggingDisabledAllForOne", None);
  let log = new_log();
  let strategy = SupervisorStrategy::all_for_one(1, RestartWindow::Unbounded).with_logging_enabled(false);
  let parent = system.actor_of_named(supervisor_props("parent", strategy.clone(), &log), "parent").expect("parent");
  let a = spawn_child_inheriting(&system, &parent, worker_props("a", &log), "a");
  let b = spawn_child_inheriting(&system, &parent, worker_props("b", &log), "b");
  system.run_until_idle();

  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&a));
  assert!(!system.is_actor_terminated(&b));

  b.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));
  assert!(system.is_actor_terminated(&b));

  let seen = entries(&log);
  for expected in ["a:pre_restart", "a:post_restart", "b:pre_restart", "b:post_restart", "a:post_stop", "b:post_stop"] {
    assert_eq!(seen.iter().filter(|e| e.as_str() == expected).count(), 1, "missing {expected} in {seen:?}");
  }
  assert!(recorder.sink_messages().is_empty(), "sink received unexpected errors: {:?}", recorder.sink_messages());
  assert!(recorder.stream_messages().is_empty(), "stream received unexpected errors: {:?}", recorder.stream_messages());
}

// T4: inline_decide (/user guardian) with logging_enabled = false restarts then stops top-level child without Error logs.
#[test]
fn logging_disabled_user_guardian_restarts_then_stops_without_publishing_error() {
  let hook_sender = Arc::new(Mutex::new(None));
  let captured_sender = Arc::clone(&hook_sender);
  let guardian =
    SupervisorStrategy::one_for_one(1).with_logging_enabled(false).with_child_terminated(move |context, child, _| {
      if child.path().name() == "top" {
        *captured_sender.lock().unwrap() = Some(context.sender());
      }
    });
  let (mut system, recorder) = setup_system("LoggingDisabledGuardian", Some(guardian));
  let log = new_log();
  let top = system.actor_of_named(worker_props("top", &log), "top").expect("top");
  system.run_until_idle();

  top.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&top));

  top.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&top));
  assert!(!system.is_terminated());
  assert_eq!(hook_sender.lock().unwrap().as_ref(), Some(&top));

  assert_eq!(entries(&log), ["top:pre_restart", "top:post_restart", "top:post_stop"]);
  assert!(recorder.sink_messages().is_empty(), "sink received unexpected errors: {:?}", recorder.sink_messages());
  assert!(recorder.stream_messages().is_empty(), "stream received unexpected errors: {:?}", recorder.stream_messages());
}

// T5: Default logging_enabled = true continues to publish one Error event per failure across handle_failed and inline_decide.
#[test]
fn default_logging_enabled_publishes_error_for_restart_stop_and_guardian() {
  let (mut system, recorder) = setup_system("DefaultLoggingEnabled", Some(SupervisorStrategy::one_for_one(1)));
  let log = new_log();

  let one_for_one = SupervisorStrategy::one_for_one(3);
  let p_restart =
    system.actor_of_named(supervisor_props("p-restart", one_for_one.clone(), &log), "p-restart").expect("p-restart");
  let c_restart =
    system.downgrade().spawn_child(&p_restart, worker_props("c-restart", &log), Some("c-restart"), one_for_one);

  let stopping = SupervisorStrategy::stopping_strategy();
  let p_stop = system.actor_of_named(supervisor_props("p-stop", stopping.clone(), &log), "p-stop").expect("p-stop");
  let c_stop = system.downgrade().spawn_child(&p_stop, worker_props("c-stop", &log), Some("c-stop"), stopping);

  let top = system.actor_of_named(worker_props("top", &log), "top").expect("top");
  system.run_until_idle();

  c_restart.tell("die", system.dead_letters());
  c_stop.tell("die", system.dead_letters());
  top.tell("die", system.dead_letters());
  system.run_until_idle();

  assert_eq!(recorder.sink_messages(), vec!["worker boom", "worker boom", "worker boom"]);
  assert_eq!(recorder.stream_messages(), vec!["worker boom", "worker boom", "worker boom"]);
}

#[test]
fn logging_disabled_resume_keeps_child_running_without_publishing_warning() {
  let log = new_log();
  let strategy = SupervisorStrategy::one_for_one(1).with_logging_enabled(false).with_decider(|_, _| Directive::Resume);
  let (mut system, recorder) = setup_system("LoggingDisabledResume", Some(strategy.clone()));
  let parent = system.actor_of_named(supervisor_props("parent", strategy.clone(), &log), "parent").expect("parent");
  let child = system.downgrade().spawn_child(&parent, worker_props("child", &log), Some("child"), strategy);
  let top = system.actor_of_named(worker_props("top", &log), "top").expect("top");
  system.run_until_idle();

  child.tell("die", system.dead_letters());
  child.tell("ping", system.dead_letters());
  system.run_until_idle();
  top.tell("die", system.dead_letters());
  top.tell("ping", system.dead_letters());
  system.run_until_idle();

  assert_eq!(entries(&log), ["child:ping", "top:ping"]);
  assert!(recorder.sink_messages().is_empty());
  assert!(recorder.stream_messages().is_empty());
  assert!(recorder.sink_warnings.lock().unwrap().is_empty());
  assert!(recorder.stream_warnings.lock().unwrap().is_empty());
}

// T6(b): Normal parent and /user decider panic do not pre-publish the child's failure before deciding.
#[test]
fn decider_panic_on_normal_parent_does_not_pre_publish_child_failure() {
  let (mut system, recorder) = setup_system("DeciderPanicNormalParent", None);
  let log = new_log();
  let grandparent_strategy = SupervisorStrategy::one_for_one(3).with_logging_enabled(false);
  let grandparent =
    system.actor_of_named(supervisor_props("gp", grandparent_strategy.clone(), &log), "gp").expect("grandparent");
  let panicking_parent_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("parent escalated"));
  let parent = system.downgrade().spawn_child(
    &grandparent,
    supervisor_props("parent", panicking_parent_strategy.clone(), &log),
    Some("parent"),
    grandparent_strategy,
  );
  let child =
    system.downgrade().spawn_child(&parent, worker_props("child", &log), Some("child"), panicking_parent_strategy);
  system.run_until_idle();

  child.tell("die", system.dead_letters());
  system.run_until_idle();

  assert_eq!(entries(&log), ["parent:pre_restart", "parent:post_restart", "child:pre_restart", "child:post_restart"]);
  assert!(
    recorder.sink_messages().is_empty(),
    "panicking parent must not pre-publish child failure: {:?}",
    recorder.sink_messages()
  );
  assert!(
    recorder.stream_messages().is_empty(),
    "panicking parent must not pre-publish child failure to stream: {:?}",
    recorder.stream_messages()
  );
}

#[test]
fn decider_panic_on_user_guardian_does_not_pre_publish_child_failure() {
  let guardian = SupervisorStrategy::default_strategy()
    .with_logging_enabled(false)
    .with_decider(|_, _| panic!("guardian escalated"));
  let (mut system, recorder) = setup_system("DeciderPanicUserGuardian", Some(guardian));
  let log = new_log();
  let top = system.actor_of_named(worker_props("top", &log), "top").expect("top");
  system.run_until_idle();

  top.tell("die", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated());
  assert_eq!(entries(&log), ["top:post_stop"]);
  assert_eq!(
    recorder.sink_messages(),
    vec!["guardian failed, shutting down system", "guardian escalated"],
    "child failure 'worker boom' must not be published before guardian decider panic"
  );
}
