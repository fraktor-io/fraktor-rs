// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The red unit test of #336 for a parent restarted by an escalation (design of
//! #234, section 11.13.20, T8).
//!
//! Pekko v2.0.0's `handleFailure` sets `currentMessage = Envelope(f, f.child,
//! system)` first, before it looks the child up
//! (`dungeon/FaultHandling.scala:306`). When the decider then throws, the
//! parent's own restart follows with that envelope still current, so its
//! `preRestart` gets `Some(Failed)` and its `sender()` is the child
//! (`ActorCell.scala:615-618`). A `PreRestartException` from that `preRestart`
//! names the class of `Failed` (`Actor.scala:225-236`).
//!
//! The test sits in the crate because the port's `Failed` is the
//! crate-internal `Failure`, whose Rust type name the expected sentence is
//! built from with `core::any::type_name`. The file is a submodule of
//! `actor_system_value_test`, beside `stage4b_tests`, so it can start a child
//! that inherits its parent's strategy through the executor's
//! `spawn_named_child`, the entry `ActorContext::actor_of` uses.

use alloc::string::{String, ToString};
use core::any::type_name;
// The declaring module (`actor_system_value_test`) is itself loaded with
// `#[path]`, so `cfg-std-forbid` cannot follow this file back to a `cfg(test)`
// declaration; the one `std` use carries the test-only guard itself.
#[cfg(test)]
use std::sync::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::error::ActorKilledException;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::logging::EventSink;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::supervision::RestartWindow;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::Failure;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::UnwindCatcher;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::FailureCause;
/// One recorded error event: the cause name, the cause's text, the source,
/// and the message.
use alloc::format;
use alloc::vec::Vec;
use core::any::Any;
#[derive(Clone, Debug)]
struct RecordedError {
  cause_name: Option<String>,
  cause_message: Option<String>,
  log_source: String,
  message: Option<String>,
}

type RecordedErrors = Arc<Mutex<Vec<RecordedError>>>;

struct RecordingSink {
  errors: RecordedErrors,
}

impl EventSink for RecordingSink {
  fn publish(&self, event: &dyn LogEvent) {
    self.errors.lock().unwrap().push(RecordedError {
      cause_name: event.cause_name().map(String::from),
      cause_message: event.cause_message().map(String::from),
      log_source: String::from(event.log_source()),
      message: event.message().map(String::from),
    });
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// The deciding actor above the parent; it restarts the parent with the
/// default strategy.
struct Guardian;

impl Actor for Guardian {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The parent: its decider panics on the child's failure, and its
/// `pre_restart` records `sender()` and then panics.
struct Escalating {
  seen_sender: Arc<Mutex<Option<ActorRef>>>,
  seen_failure_message: Arc<Mutex<Option<bool>>>,
}

impl Actor for Escalating {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    *self.seen_sender.lock().unwrap() = Some(context.sender());
    *self.seen_failure_message.lock().unwrap() = Some(message.is_some_and(|msg| msg.is::<Failure>()));
    panic!("Don't wanna!");
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3).with_decider(|_, _| panic!("Parent won't"))
  }
}

/// The child: it fails on `boom`.
struct Failing;

impl Actor for Failing {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"boom"), "Expected");
    Ok(())
  }
}

#[test]
fn a_parent_restarted_by_an_escalation_sees_the_failure_as_its_message_and_the_child_as_its_sender() {
  // T8. The parent's decider panics with "Parent won't" (a `&'static str`)
  // on the child's failure; the guardian's default strategy restarts the
  // parent; the parent's `pre_restart` panics. The text names the class of
  // the decider's panic and the class of `Failed` (the port's `Failure`), and
  // `sender()` in that `pre_restart` is the child.
  let errors: RecordedErrors = Arc::new(Mutex::new(Vec::new()));
  let mut system = ActorSystem::with_failure_catcher(
    "PreRestartEscalation",
    Arc::new(ChannelBoundary::new()),
    Arc::new(UnwindCatcher),
  );
  system.set_event_sink(Arc::new(RecordingSink { errors: Arc::clone(&errors) }));
  let guardian = system.actor_of(Props::new(|| Guardian));
  let seen_sender = Arc::new(Mutex::new(None));
  let seen_failure_message = Arc::new(Mutex::new(None));
  let parent = system.downgrade().spawn_child(
    &guardian,
    Props::new({
      let seen_sender = Arc::clone(&seen_sender);
      let seen_failure_message = Arc::clone(&seen_failure_message);
      move || Escalating {
        seen_sender: Arc::clone(&seen_sender),
        seen_failure_message: Arc::clone(&seen_failure_message),
      }
    }),
    Some("p"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();
  let child = system
    .executor
    .spawn_named_child(&parent, Props::new(|| Failing), "c")
    .expect("the parent takes a child that inherits its strategy");
  system.run_until_idle();

  child.tell("boom", guardian);
  system.run_until_idle();

  let recorded = errors.lock().unwrap().clone();
  let pre_restart: Vec<&RecordedError> =
    recorded.iter().filter(|error| error.cause_name.as_deref() == Some("PreRestartException")).collect();
  assert_eq!(pre_restart.len(), 1, "{recorded:?}");
  let expected = format!(
    "{}: exception in preRestart(class {}, class {})",
    parent.path(),
    type_name::<&str>(),
    type_name::<Failure>()
  );
  assert_eq!(pre_restart[0].cause_message.as_deref(), Some(expected.as_str()));
  assert_eq!(pre_restart[0].log_source, parent.path().to_string());
  assert_eq!(pre_restart[0].message.as_deref(), Some("Don't wanna!"));

  let seen = seen_sender.lock().unwrap().clone();
  assert_eq!(
    seen.map(|sender| sender.path().to_string()),
    Some(child.path().to_string()),
    "`sender()` in the parent's `pre_restart` is not the failed child"
  );
  assert_eq!(
    *seen_failure_message.lock().unwrap(),
    Some(true),
    "`message` in the parent's `pre_restart` is not `Some(Failure)`"
  );
}

/// An all-for-one guardian that restarts all children when one fails.
struct AllForOneGuardian;

impl Actor for AllForOneGuardian {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded)
  }
}

/// A leaf actor that does nothing.
struct Leaf;

impl Actor for Leaf {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A parent whose child-terminated hook tries to spawn a replacement child
/// while the parent is terminating, ignores the `Err`, and returns normally.
struct RefusingHookParent;

impl Actor for RefusingHookParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3).with_child_terminated(|context, _child, _siblings| {
      let _ = context.actor_of(Props::new(|| Leaf), "replacement");
    })
  }
}

/// A sibling whose `pre_restart` panics so `PreRestartException` exposes the
/// `cause_type` carried by the all-for-one restart.
struct FailingPreRestartSibling;

impl Actor for FailingPreRestartSibling {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    panic!("sibling pre_restart boom");
  }
}

#[test]
fn child_terminated_hook_refusal_reports_illegal_state_exception_as_cause_type() {
  // #413: when a terminating parent's `handleChildTerminated` hook attempts to
  // create a child and returns normally after the refusal, the failure
  // escalated to the grandparent must carry `IllegalStateException` as its
  // `cause_type` (matching Pekko's `Children.attachChild` + `FaultHandling`),
  // not `&str`.
  let errors: RecordedErrors = Arc::new(Mutex::new(Vec::new()));
  let mut system = ActorSystem::with_failure_catcher(
    "ChildTerminatedHookRefusalCauseType",
    Arc::new(ChannelBoundary::new()),
    Arc::new(UnwindCatcher),
  );
  system.set_event_sink(Arc::new(RecordingSink { errors: Arc::clone(&errors) }));

  let grandfather = system.actor_of(Props::new(|| AllForOneGuardian));
  system.run_until_idle();

  let (parent, sibling) = {
    let executor = &system.executor;
    let parent = executor
      .spawn_named_child(&grandfather, Props::new(|| RefusingHookParent), "p")
      .expect("grandfather accepts parent");
    let sibling = executor
      .spawn_named_child(&grandfather, Props::new(|| FailingPreRestartSibling), "s")
      .expect("grandfather accepts sibling");
    (parent, sibling)
  };
  system.run_until_idle();

  let _grandchild =
    system.executor.spawn_named_child(&parent, Props::new(|| Leaf), "c").expect("parent accepts grandchild");
  system.run_until_idle();

  system.stop(&parent);
  system.run_until_idle();

  let recorded = errors.lock().unwrap().clone();
  let hook_errors: Vec<&RecordedError> = recorded
    .iter()
    .filter(|error| {
      error.cause_name.as_deref() == Some("IllegalStateException")
        && error.message.as_deref() == Some("handleChildTerminated failed")
    })
    .collect();
  assert_eq!(hook_errors.len(), 1, "{recorded:?}");

  let pre_restart: Vec<&RecordedError> =
    recorded.iter().filter(|error| error.cause_name.as_deref() == Some("PreRestartException")).collect();
  assert_eq!(pre_restart.len(), 1, "{recorded:?}");
  let expected =
    format!("{}: exception in preRestart(class {}, None)", sibling.path(), type_name::<IllegalStateException>());
  assert_eq!(pre_restart[0].cause_message.as_deref(), Some(expected.as_str()));
  assert_eq!(pre_restart[0].log_source, sibling.path().to_string());
  assert_eq!(pre_restart[0].message.as_deref(), Some("sibling pre_restart boom"));
}

#[test]
fn actor_killed_exception_preserves_message_and_display() {
  let error = ActorKilledException::new("Kill");
  assert_eq!(error.message(), "Kill");
  assert_eq!(error.to_string(), "Kill");
}
