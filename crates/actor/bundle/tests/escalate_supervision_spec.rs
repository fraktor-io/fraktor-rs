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

// Regression tests for #398 (`Directive::Escalate`) and #395 (suppressing
// supervision error publication on `Directive::Escalate` and decider panic).
//
// Verified against Pekko v2.0.0 (`actor/FaultHandling.scala:161-163`,
// `:365-389`, `:404-422`; `dungeon/FaultHandling.scala:215-245`, `:305-325`;
// `ActorRefProvider.scala:525-529`). These cases are not ported from a single
// Pekko spec file and are not counted in the ledger.

use core::any::Any;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureKind, GuardianSupervisorStrategy, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::message::Message;

use core::any::TypeId;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SYSTEM_NAME: &str = "EscalateSpec";
const GUARDIAN_FAILED: &str = "guardian failed, shutting down system";

type Log = Arc<Mutex<Vec<String>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ErrorRecord {
  source: String,
  cause_name: Option<String>,
  message: String,
  cause_message: Option<String>,
  cause_type_id: Option<TypeId>,
}

#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<ErrorRecord>>,
}

impl ErrorSink {
  fn snapshot(&self) -> Vec<ErrorRecord> {
    self.errors.lock().expect("error sink lock").clone()
  }
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().expect("error sink lock").push(ErrorRecord {
        source: event.log_source().to_string(),
        cause_name: event.cause_name().map(String::from),
        message: event.message().expect("the event carries a message").to_string(),
        cause_message: event.cause_message().map(String::from),
        cause_type_id: event.cause_type_id(),
      });
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct SpawnChild {
  name: &'static str,
  props: Props,
  out: Arc<Mutex<Option<ActorRef>>>,
}

struct SupervisorNode {
  name: &'static str,
  strategy: SupervisorStrategy,
  log: Log,
  children: Vec<ActorRef>,
}

impl SupervisorNode {
  fn record(&self, event: &str) {
    self.log.lock().expect("log lock").push(format!("{}:{event}", self.name));
  }
}

impl Actor for SupervisorNode {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(req) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(req.props.clone(), req.name).expect("spawn child");
      self.children.push(child.clone());
      *req.out.lock().expect("spawn reply lock") = Some(child);
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.record("pre_restart");
    for child in &self.children {
      context.stop(child);
    }
    self.post_stop()?;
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

struct WorkerLeaf {
  name: &'static str,
  fail_message: &'static str,
  log: Log,
}

impl WorkerLeaf {
  fn record(&self, event: &str) {
    self.log.lock().expect("log lock").push(format!("{}:{event}", self.name));
  }
}

impl Actor for WorkerLeaf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("fail") => panic!("{}", self.fail_message),
      | Some("ping") => self.record("ping"),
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

struct FailingStartLeaf {
  log: Log,
}

impl Actor for FailingStartLeaf {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    panic!("init-boom");
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      self.log.lock().expect("log lock").push(String::from("init-leaf:ping"));
    };
    Ok(())
  }
}

struct PostRestartFailingLeaf {
  instance: usize,
  log: Log,
}

impl Actor for PostRestartFailingLeaf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"fail"), "first-fail");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.log.lock().expect("log lock").push(format!("leaf:post_restart({})", self.instance));
    assert!(self.instance < 2, "post-restart-boom");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.lock().expect("log lock").push(format!("leaf:post_stop({})", self.instance));
    Ok(())
  }
}

fn new_log() -> Log {
  Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
  log.lock().expect("log lock").clone()
}

fn system_with_sink(setup: ActorSystemSetup) -> (ActorSystem, Arc<ErrorSink>) {
  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
  (system, sink)
}

fn supervisor_props(name: &'static str, strategy: SupervisorStrategy, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || SupervisorNode { name, strategy: strategy.clone(), log: Arc::clone(&log), children: Vec::new() })
}

fn worker_props(name: &'static str, fail_message: &'static str, log: &Log) -> Props {
  let log = Arc::clone(log);
  Props::new(move || WorkerLeaf { name, fail_message, log: Arc::clone(&log) })
}

fn post_restart_failing_props(log: &Log) -> Props {
  let instances = Arc::new(AtomicUsize::new(0));
  let log = Arc::clone(log);
  Props::new(move || {
    let instance = instances.fetch_add(1, Ordering::SeqCst) + 1;
    PostRestartFailingLeaf { instance, log: Arc::clone(&log) }
  })
}

fn spawn_child_under(system: &mut ActorSystem, parent: &ActorRef, name: &'static str, props: Props) -> ActorRef {
  let out = Arc::new(Mutex::new(None));
  parent.tell(SpawnChild { name, props, out: Arc::clone(&out) }, system.dead_letters());
  system.run_until_idle();
  let child = out.lock().expect("spawn reply lock").clone().expect("child spawned");
  child
}

fn user_path() -> String {
  ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("root path").with_child("user").to_string()
}

// R1 (Restart): a normal parent returning `Directive::Escalate` suspends itself
// and its other children and forwards the child's original cause to the
// grandparent, which restarts the parent.
#[test]
fn r1_normal_parent_escalate_restarts_parent_with_child_cause() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let decisions: Arc<Mutex<Vec<(ActorRef, FailureKind)>>> = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&decisions);
  let grandparent_strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, cause| {
    observed.lock().expect("decisions lock").push((child.clone(), cause.kind()));
    Directive::Restart
  });
  let parent_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate);

  let grandparent =
    system.actor_of_named(supervisor_props("grandparent", grandparent_strategy, &log), "grandparent").expect("gp");
  let parent =
    spawn_child_under(&mut system, &grandparent, "parent", supervisor_props("parent", parent_strategy, &log));
  let failing = spawn_child_under(&mut system, &parent, "failing", worker_props("failing", "child-boom", &log));
  let sibling = spawn_child_under(&mut system, &parent, "sibling", worker_props("sibling", "unused", &log));

  failing.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*decisions.lock().expect("decisions lock"), vec![(parent.clone(), FailureKind::MessageHandling)]);
  assert!(!system.is_actor_terminated(&parent), "grandparent restarted parent");
  assert!(system.is_actor_terminated(&failing), "parent pre_restart stopped failing child");
  assert!(system.is_actor_terminated(&sibling), "parent pre_restart stopped sibling");
  let recorded = entries(&log);
  assert!(recorded.contains(&String::from("parent:pre_restart")), "{recorded:?}");
  assert!(recorded.contains(&String::from("parent:post_restart")), "{recorded:?}");
  assert!(recorded.contains(&String::from("sibling:post_stop")), "{recorded:?}");

  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "only grandparent publishes the escalated error: {errors:?}");
  assert_eq!(errors[0].source, parent.path().to_string());
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<String>()));
  assert_eq!(errors[0].message, "child-boom");

  system.terminate();
}

// R1 (Stop): grandparent choosing `Directive::Stop` on an escalated failure
// terminates the parent and its children while reporting the child's cause.
#[test]
fn r1_normal_parent_escalate_stops_parent_with_child_cause() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let parent_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate);

  let grandparent = system
    .actor_of_named(supervisor_props("grandparent", SupervisorStrategy::stopping_strategy(), &log), "grandparent")
    .expect("gp");
  let parent =
    spawn_child_under(&mut system, &grandparent, "parent", supervisor_props("parent", parent_strategy, &log));
  let failing = spawn_child_under(&mut system, &parent, "failing", worker_props("failing", "stop-boom", &log));
  let sibling = spawn_child_under(&mut system, &parent, "sibling", worker_props("sibling", "unused", &log));

  failing.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_actor_terminated(&parent));
  assert!(system.is_actor_terminated(&failing));
  assert!(system.is_actor_terminated(&sibling));
  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "only grandparent publishes the escalated error: {errors:?}");
  assert_eq!(errors[0].source, parent.path().to_string());
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<String>()));
  assert_eq!(errors[0].message, "stop-boom");

  system.terminate();
}

// R2 (#395): multi-hop `Directive::Escalate` suppresses intermediate error
// publication; only the handling ancestor publishes a single `Error` with the
// leaf child's original message.
#[test]
fn r2_multi_hop_escalate_publishes_only_at_handling_ancestor() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let escalate = || SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate);

  let great_gp = system
    .actor_of_named(supervisor_props("great-gp", SupervisorStrategy::stopping_strategy(), &log), "great-gp")
    .expect("great-gp");
  let grandparent =
    spawn_child_under(&mut system, &great_gp, "grandparent", supervisor_props("grandparent", escalate(), &log));
  let parent = spawn_child_under(&mut system, &grandparent, "parent", supervisor_props("parent", escalate(), &log));
  let child = spawn_child_under(&mut system, &parent, "child", worker_props("child", "deep-boom", &log));

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_actor_terminated(&grandparent));
  assert!(system.is_actor_terminated(&parent));
  assert!(system.is_actor_terminated(&child));

  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "intermediate escalating supervisors must publish 0 errors: {errors:?}");
  assert_eq!(errors[0].source, grandparent.path().to_string());
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<String>()));
  assert_eq!(errors[0].message, "deep-boom");

  system.terminate();
}

// R3: `AllForOne` with `Directive::Escalate` does not apply local sibling
// restart/stop or consume sibling retry budgets; it escalates identically to
// `OneForOne`.
#[test]
fn r3_all_for_one_escalate_propagates_without_local_sibling_action() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let gp_decisions: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&gp_decisions);
  let gp_strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, _| {
    observed.lock().expect("gp decisions lock").push(child.clone());
    Directive::Stop
  });
  let parent_strategy =
    SupervisorStrategy::all_for_one(0, RestartWindow::Unbounded).with_decider(|_, _| Directive::Escalate);

  let grandparent =
    system.actor_of_named(supervisor_props("grandparent", gp_strategy, &log), "grandparent").expect("gp");
  let parent =
    spawn_child_under(&mut system, &grandparent, "parent", supervisor_props("parent", parent_strategy, &log));
  let child_a = spawn_child_under(&mut system, &parent, "child-a", worker_props("child-a", "afo-boom", &log));
  let child_b = spawn_child_under(&mut system, &parent, "child-b", worker_props("child-b", "unused", &log));

  child_a.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*gp_decisions.lock().expect("gp decisions lock"), vec![parent.clone()]);
  assert!(system.is_actor_terminated(&parent));
  assert!(system.is_actor_terminated(&child_a));
  assert!(system.is_actor_terminated(&child_b));
  let recorded = entries(&log);
  assert!(!recorded.contains(&String::from("child-b:pre_restart")), "{recorded:?}");
  assert!(!recorded.contains(&String::from("child-b:post_restart")), "{recorded:?}");
  assert!(recorded.contains(&String::from("parent:post_stop")), "{recorded:?}");

  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "AllForOne escalate must publish only at grandparent: {errors:?}");
  assert_eq!(errors[0].source, parent.path().to_string());
  assert_eq!(errors[0].message, "afo-boom");

  system.terminate();
}

// R4: `OneForOne(0)` with `Directive::Escalate` must not convert `Escalate`
// into `Stop` due to `max_retries == 0`.
#[test]
fn r4_one_for_one_zero_retries_escalate_is_not_converted_to_stop() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let gp_decisions: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&gp_decisions);
  let gp_strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, _| {
    observed.lock().expect("gp decisions lock").push(child.clone());
    Directive::Stop
  });
  let parent_strategy = SupervisorStrategy::one_for_one(0).with_decider(|_, _| Directive::Escalate);

  let grandparent =
    system.actor_of_named(supervisor_props("grandparent", gp_strategy, &log), "grandparent").expect("gp");
  let parent =
    spawn_child_under(&mut system, &grandparent, "parent", supervisor_props("parent", parent_strategy, &log));
  let child = spawn_child_under(&mut system, &parent, "child", worker_props("child", "zero-retry-boom", &log));

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert_eq!(*gp_decisions.lock().expect("gp decisions lock"), vec![parent.clone()]);
  assert!(system.is_actor_terminated(&parent));
  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "{errors:?}");
  assert_eq!(errors[0].source, parent.path().to_string());
  assert_eq!(errors[0].message, "zero-retry-boom");

  system.terminate();
}

// R5: non-`MessageHandling` failure kinds (`Initialization`, `Killed`,
// `PostRestart`) survive `Directive::Escalate` without being downgraded to
// `MessageHandling`, so a grandparent using `default_strategy()` chooses `Stop`.
#[test]
fn r5_escalate_preserves_initialization_killed_and_post_restart_failure_kinds() {
  // 5a: Initialization
  {
    let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
    let log = new_log();
    let parent_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate);
    let grandparent = system
      .actor_of_named(supervisor_props("gp-init", SupervisorStrategy::default_strategy(), &log), "gp-init")
      .expect("gp-init");
    let parent =
      spawn_child_under(&mut system, &grandparent, "parent-init", supervisor_props("parent", parent_strategy, &log));
    let init_log = Arc::clone(&log);
    let child = spawn_child_under(
      &mut system,
      &parent,
      "failing-init",
      Props::new(move || FailingStartLeaf { log: Arc::clone(&init_log) }),
    );

    assert!(system.is_actor_terminated(&parent), "default_strategy must Stop parent on escalated Initialization");
    let errors = sink.snapshot();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].source, parent.path().to_string());
    assert_eq!(errors[0].cause_name.as_deref(), Some("ActorInitializationException"));
    assert_eq!(
      errors[0].cause_message,
      Some(format!("{}: exception during creation, root cause message: [init-boom]", child.path()))
    );
    assert_eq!(errors[0].cause_type_id, Some(core::any::TypeId::of::<&str>()));
    system.terminate();
  }

  // 5b: Killed
  {
    let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
    let log = new_log();
    let parent_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate);
    let grandparent = system
      .actor_of_named(supervisor_props("gp-kill", SupervisorStrategy::default_strategy(), &log), "gp-kill")
      .expect("gp-kill");
    let parent =
      spawn_child_under(&mut system, &grandparent, "parent-kill", supervisor_props("parent", parent_strategy, &log));
    let child = spawn_child_under(&mut system, &parent, "killed-child", worker_props("child", "unused", &log));

    child.tell(Kill, system.dead_letters());
    system.run_until_idle();

    assert!(system.is_actor_terminated(&parent), "default_strategy must Stop parent on escalated Killed");
    let errors = sink.snapshot();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].source, parent.path().to_string());
    assert_eq!(errors[0].cause_name.as_deref(), Some("ActorKilledException"));
    system.terminate();
  }

  // 5c: PostRestart
  {
    let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
    let log = new_log();
    let parent_strategy = SupervisorStrategy::one_for_one(3).with_decider(|_, cause| {
      if cause.kind() == FailureKind::PostRestart {
        Directive::Escalate
      } else {
        Directive::Restart
      }
    });
    let grandparent = system
      .actor_of_named(supervisor_props("gp-pr", SupervisorStrategy::default_strategy(), &log), "gp-pr")
      .expect("gp-pr");
    let parent =
      spawn_child_under(&mut system, &grandparent, "parent-pr", supervisor_props("parent", parent_strategy, &log));
    let child = spawn_child_under(&mut system, &parent, "pr-child", post_restart_failing_props(&log));

    child.tell("fail", system.dead_letters());
    system.run_until_idle();

    assert!(system.is_actor_terminated(&parent), "default_strategy must Stop parent on escalated PostRestart");
    let errors = sink.snapshot();
    assert_eq!(errors.len(), 2, "1 for initial Restart + 1 for escalated PostRestart at parent: {errors:?}");
    assert_eq!(errors[0].source, child.path().to_string());
    assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
    assert_eq!(errors[0].message, "first-fail");
    assert_eq!(errors[1].source, parent.path().to_string());
    assert_eq!(errors[1].cause_name.as_deref(), Some("PostRestartException"));
    assert_eq!(errors[1].message, "post-restart-boom");
    assert!(
      errors[1].cause_message.as_deref().is_some_and(|msg| msg.contains("exception in postRestart(class ")),
      "escalated PostRestart must keep its cause_message wrapper: {:?}",
      errors[1]
    );
    let expected_path = format!("{}: exception in postRestart(", child.path());
    assert!(
      errors[1].cause_message.as_deref().is_some_and(|message| message.starts_with(&expected_path)),
      "the PostRestart cause must name the restarting child, whose path differs from the event source: {:?}",
      errors[1]
    );
    system.terminate();
  }
}

// R6 (MessageHandling): `/user` guardian escalating a top-level child's failure
// publishes exactly 2 errors (guardian shutdown + `/user` failure with the
// child's original message), stops all top-level actors, and terminates the
// system.
#[test]
fn r6_user_guardian_escalate_publishes_two_errors_with_child_cause_and_terminates() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
    SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Escalate)
  }));
  let (mut system, sink) = system_with_sink(setup);
  let log = new_log();

  let a = system.actor_of_named(worker_props("a", "boom", &log), "a").expect("a");
  let _b = system.actor_of_named(worker_props("b", "unused", &log), "b").expect("b");
  system.run_until_idle();

  a.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "system must terminate when /user escalates");
  let recorded = entries(&log);
  assert_eq!(recorded.iter().filter(|entry| entry.as_str() == "a:post_stop").count(), 1, "{recorded:?}");
  assert_eq!(recorded.iter().filter(|entry| entry.as_str() == "b:post_stop").count(), 1, "{recorded:?}");

  let errors = sink.snapshot();
  assert_eq!(errors.len(), 2, "child failure must not be pre-published before /user escalates: {errors:?}");
  assert_eq!(errors[0].source, "LocalActorRefProvider");
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<String>()));
  assert_eq!(errors[0].message, GUARDIAN_FAILED);
  assert_eq!(errors[1].source, user_path());
  assert_eq!(errors[1].cause_name.as_deref(), Some(core::any::type_name::<String>()));
  assert_eq!(errors[1].message, "boom");
  assert!(errors.iter().all(|error| error.cause_type_id == Some(core::any::TypeId::of::<String>())));
}

#[test]
fn user_guardian_escalation_keeps_the_initialization_failure_origin() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
    SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate)
  }));
  let (mut system, sink) = system_with_sink(setup);
  let log = new_log();
  let child =
    system.actor_of_named(Props::new(move || FailingStartLeaf { log: Arc::clone(&log) }), "failing-start").unwrap();
  system.run_until_idle();

  assert!(system.is_terminated());
  let errors = sink.snapshot();
  assert_eq!(errors.len(), 2, "the child's failure must not be published before Escalate: {errors:?}");
  assert_eq!(errors[1].source, user_path());
  assert_eq!(errors[1].cause_name.as_deref(), Some("ActorInitializationException"));
  assert_eq!(
    errors[1].cause_message,
    Some(format!("{}: exception during creation, root cause message: [init-boom]", child.path()))
  );
  assert!(errors.iter().all(|error| error.cause_type_id == Some(core::any::TypeId::of::<&str>())));
}

// R6 (PostRestart): `/user` guardian escalating a `FailureKind::PostRestart`
// preserves the `PostRestartException` cause name and `cause_message` wrapper.
#[test]
fn r6_user_guardian_escalate_preserves_post_restart_cause_wrapper() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(|| {
    SupervisorStrategy::one_for_one(3).with_decider(|_, cause| {
      if cause.kind() == FailureKind::PostRestart {
        Directive::Escalate
      } else {
        Directive::Restart
      }
    })
  }));
  let (mut system, sink) = system_with_sink(setup);
  let log = new_log();

  let a = system.actor_of_named(post_restart_failing_props(&log), "a").expect("a");
  system.run_until_idle();

  a.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_terminated(), "system must terminate when /user escalates PostRestart");
  let errors = sink.snapshot();
  assert_eq!(errors.len(), 3, "1 for initial Restart + 2 for /user guardian_failed: {errors:?}");
  assert_eq!(errors[0].source, a.path().to_string());
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
  assert_eq!(errors[0].message, "first-fail");
  assert_eq!(errors[1].source, "LocalActorRefProvider");
  assert_eq!(errors[1].cause_name.as_deref(), Some("PostRestartException"));
  assert_eq!(errors[1].message, GUARDIAN_FAILED);
  assert_eq!(errors[1].cause_type_id, Some(core::any::TypeId::of::<&str>()));
  assert_eq!(errors[2].source, user_path());
  assert_eq!(errors[2].cause_name.as_deref(), Some("PostRestartException"));
  assert_eq!(errors[2].message, "post-restart-boom");
  assert_eq!(errors[2].cause_type_id, Some(core::any::TypeId::of::<&str>()));
  assert!(
    errors[2].cause_message.as_deref().is_some_and(|msg| msg.contains("exception in postRestart(class ")),
    "/user PostRestart escalation must keep its cause_message wrapper: {:?}",
    errors[2]
  );
}

// R7: a `FunctionRef` parent returning `Directive::Escalate` publishes 0
// errors, resumes a created child with the failure cause so it keeps processing
// messages, and does not resume a child whose `pre_start` failed.
#[test]
fn r7_function_ref_parent_escalate_resumes_created_child_and_skips_uncreated_child() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let fn_parent = system.function_ref("fn-parent", |_: Option<&ActorRef>, _: Message| {});
  let escalate = SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Escalate);

  // Created child: resumes and handles subsequent messages with 0 errors published.
  let created = system.downgrade().spawn_child(
    &fn_parent,
    worker_props("fn-child", "fn-boom", &log),
    Some("fn-child"),
    escalate.clone(),
  );
  created.tell("ping", system.dead_letters());
  created.tell("fail", system.dead_letters());
  created.tell("ping", system.dead_letters());
  system.run_until_idle();

  assert!(sink.snapshot().is_empty(), "FunctionRef Escalate must publish 0 errors: {:?}", sink.snapshot());
  assert!(!system.is_actor_terminated(&created));
  assert_eq!(entries(&log), ["fn-child:ping", "fn-child:ping"]);

  // Uncreated child (pre_start failure): no Resume, 0 errors published.
  let init_log = Arc::clone(&log);
  let uncreated = system.downgrade().spawn_child(
    &fn_parent,
    Props::new(move || FailingStartLeaf { log: Arc::clone(&init_log) }),
    Some("fn-init-fail"),
    escalate,
  );
  uncreated.tell("ping", system.dead_letters());
  system.run_until_idle();

  assert!(
    sink.snapshot().is_empty(),
    "FunctionRef Escalate on init failure must publish 0 errors: {:?}",
    sink.snapshot()
  );
  assert!(!entries(&log).contains(&String::from("init-leaf:ping")), "uncreated child must not be resumed");

  system.terminate();
}

// R8 (normal parent `handle_failed` path): when a normal parent's decider
// panics, the child's original failure is not published; only the parent's
// decider panic propagates to the grandparent and is published once there.
#[test]
fn r8_decider_panicked_normal_parent_publishes_only_grandparent_error() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let panicking_parent = SupervisorStrategy::one_for_one(3).with_decider(|_, _| -> Directive {
    panic!("parent decider panic");
  });

  let grandparent = system
    .actor_of_named(supervisor_props("gp-panic", SupervisorStrategy::stopping_strategy(), &log), "gp-panic")
    .expect("gp-panic");
  let parent =
    spawn_child_under(&mut system, &grandparent, "parent-panic", supervisor_props("parent", panicking_parent, &log));
  let child =
    spawn_child_under(&mut system, &parent, "child-panic", worker_props("child", "child-original-boom", &log));

  child.tell("fail", system.dead_letters());
  system.run_until_idle();

  assert!(system.is_actor_terminated(&parent));
  assert!(system.is_actor_terminated(&child));
  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "child failure must not be published when parent decider panics: {errors:?}");
  assert_eq!(errors[0].source, parent.path().to_string());
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
  assert_eq!(errors[0].message, "parent decider panic");

  system.terminate();
}

// R8 (`inline_decide` / `/system` guardian path): when an inline decider
// panics, the child's original failure is not published; only the decider panic
// is published directly on `inline_decide`, and the created child resumes. The
// guardian asks the strategy given at the spawn for every failure only when it
// is all-for-one.
#[test]
fn r8_decider_panicked_below_the_system_guardian_publishes_only_decider_panic() {
  let (mut system, sink) = system_with_sink(ActorSystemSetup::empty());
  let log = new_log();
  let guardian = system.system_guardian();
  let panicking_strategy =
    SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(|_, _| -> Directive {
      panic!("inline decider panic");
    });

  let child = system.downgrade().spawn_child(
    &guardian,
    worker_props("inline-child", "inline-child-original-boom", &log),
    Some("inline-child"),
    panicking_strategy,
  );
  child.tell("ping", system.dead_letters());
  child.tell("fail", system.dead_letters());
  child.tell("ping", system.dead_letters());
  system.run_until_idle();

  assert!(!system.is_actor_terminated(&child));
  assert_eq!(entries(&log), ["inline-child:ping", "inline-child:ping"]);
  let errors = sink.snapshot();
  assert_eq!(errors.len(), 1, "original child failure must not be published when inline decider panics: {errors:?}");
  assert_eq!(errors[0].source, child.path().to_string());
  assert_eq!(errors[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
  assert_eq!(errors[0].message, "inline decider panic");

  system.terminate();
}
