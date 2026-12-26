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

//! Replays the named runs of `../kernel/specs/interface/actor_system_scope_termination_contract.qnt`
//! (GAP-LC-004, #132) against real `ActorSystem` drop/scope-exit execution.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use serde::Deserialize;

struct TrackedActor {
  released: Arc<AtomicBool>,
}

impl Actor for TrackedActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

impl Drop for TrackedActor {
  fn drop(&mut self) {
    self.released.store(true, Ordering::Relaxed);
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  in_scope: bool,
  scope_exited: bool,
  actor_spawned: bool,
  actor_released: bool,
  boundary_has_pending: bool,
  terminated: bool,
  when_terminated_completed: bool,
  post_exit_sent: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: ModelState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PositiveTraces {
  scope_exit_terminates_system_test: Vec<Step>,
  scope_exit_with_idle_system_test: Vec<Step>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct NegativeTraces {
  drop_skips_termination_breaks_invariant_test: Vec<Step>,
  drop_leaves_boundary_pending_breaks_invariant_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: ModelState,
  actual: ModelState,
}

struct Harness {
  boundary: Arc<ChannelBoundary>,
  system: Option<ActorSystem>,
  when_terminated: Option<TerminationFuture>,
  terminated_callback_ran: Arc<AtomicBool>,
  actor: Option<ActorRef>,
  without_mailbox: Option<ActorRef>,
  released: Arc<AtomicBool>,
  scope_exited: bool,
  post_exit_sent: bool,
}

impl Harness {
  fn new() -> Self {
    Self {
      boundary: Arc::new(ChannelBoundary::new()),
      system: None,
      when_terminated: None,
      terminated_callback_ran: Arc::new(AtomicBool::new(false)),
      actor: None,
      without_mailbox: None,
      released: Arc::new(AtomicBool::new(false)),
      scope_exited: false,
      post_exit_sent: false,
    }
  }

  fn observe(&self) -> ModelState {
    let terminated = self
      .system
      .as_ref()
      .map_or_else(|| self.terminated_callback_ran.load(Ordering::Relaxed), ActorSystem::is_terminated);
    let when_terminated_completed = self.when_terminated.as_ref().is_some_and(TerminationFuture::is_completed);
    ModelState {
      in_scope: self.system.is_some(),
      scope_exited: self.scope_exited,
      actor_spawned: self.actor.is_some(),
      actor_released: self.released.load(Ordering::Relaxed),
      boundary_has_pending: self.boundary.has_pending(),
      terminated,
      when_terminated_completed,
      post_exit_sent: self.post_exit_sent,
    }
  }

  fn apply(&mut self, action: &str) {
    if action.starts_with("init") {
      *self = Self::new();
      return;
    }
    match action {
      | "enterScope" => {
        let system = ActorSystem::new("ActorSystemScopeTerminationMbt", Arc::clone(&self.boundary) as Arc<_>);
        let flag = Arc::clone(&self.terminated_callback_ran);
        system
          .register_on_termination(move || {
            flag.store(true, Ordering::Relaxed);
          })
          .expect("running system accepts termination callback");
        let when_terminated = system.when_terminated();
        let without_mailbox = system.guardian();
        self.when_terminated = Some(when_terminated);
        self.without_mailbox = Some(without_mailbox);
        self.system = Some(system);
      },
      | "spawnActor" => {
        let system = self.system.as_mut().expect("system must be in scope");
        let released = Arc::clone(&self.released);
        let actor = system.actor_of(Props::new(move || TrackedActor { released: Arc::clone(&released) }));
        system.run_until_idle();
        self.actor = Some(actor);
      },
      | "sendInScope" => {
        let actor = self.actor.as_ref().expect("actor must be spawned");
        let without_mailbox = self.without_mailbox.as_ref().expect("the user guardian must exist");
        actor.tell((), actor.no_sender());
        self.boundary.post(Envelope::new(without_mailbox.clone(), Message::new(()), without_mailbox.no_sender()));
      },
      | "leaveScope" => {
        drop(self.system.take());
        self.scope_exited = true;
      },
      | "sendAfterScope" => {
        if let Some(actor) = self.actor.as_ref() {
          actor.tell((), actor.no_sender());
        }
        if let Some(without_mailbox) = self.without_mailbox.as_ref() {
          self.boundary.post(Envelope::new(without_mailbox.clone(), Message::new(()), without_mailbox.no_sender()));
        }
        self.post_exit_sent = true;
      },
      | "idle" => {},
      | other => panic!("unexpected action in actor_system_scope_termination trace: {other}"),
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut harness = Harness::new();
  for step in steps {
    harness.apply(&step.action);
    let actual = harness.observe();
    if actual != step.state {
      return Err(Difference { action: step.action.clone(), model: step.state, actual });
    }
  }
  Ok(())
}

#[test]
fn actor_system_scope_termination_replays_positive_runs() {
  let traces: PositiveTraces = itf::from_str(include_str!("actor_system_scope_termination_traces.json"))
    .expect("decode positive actor_system_scope_termination traces");

  for (name, steps) in [
    ("scopeExitTerminatesSystemTest", &traces.scope_exit_terminates_system_test),
    ("scopeExitWithIdleSystemTest", &traces.scope_exit_with_idle_system_test),
  ] {
    assert!(!steps.is_empty(), "{name} must have steps");
    if let Err(diff) = replay(steps) {
      panic!("{name} diverged at {}: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

#[test]
fn actor_system_scope_termination_rejects_negative_controls() {
  let traces: NegativeTraces = itf::from_str(include_str!("actor_system_scope_termination_negative_traces.json"))
    .expect("decode negative actor_system_scope_termination traces");

  let expected_actual = ModelState {
    in_scope: false,
    scope_exited: true,
    actor_spawned: true,
    actor_released: true,
    boundary_has_pending: false,
    terminated: true,
    when_terminated_completed: true,
    post_exit_sent: false,
  };

  for (name, steps, expected_model) in [
    (
      "dropSkipsTerminationBreaksInvariantTest",
      &traces.drop_skips_termination_breaks_invariant_test,
      ModelState {
        actor_released: false,
        boundary_has_pending: true,
        terminated: false,
        when_terminated_completed: false,
        ..expected_actual
      },
    ),
    (
      "dropLeavesBoundaryPendingBreaksInvariantTest",
      &traces.drop_leaves_boundary_pending_breaks_invariant_test,
      ModelState { boundary_has_pending: true, ..expected_actual },
    ),
  ] {
    assert!(!steps.is_empty(), "{name} must have steps");
    let diff = replay(steps).expect_err(&format!("{name} must diverge from real ActorSystem drop"));
    assert_eq!(diff.action, "leaveScope", "{name} diverged at unexpected action");
    assert_eq!(diff.model, expected_model, "{name} expected model state mismatch");
    assert_eq!(diff.actual, expected_actual, "{name} actual runtime state mismatch");
  }
}
