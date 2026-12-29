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

//! Replays Quint router creation traces through both actor creation entry points.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};
use core::any::TypeId;
use fraktor_actor_domain::actor::DeploySetting;

use fraktor_actor_port::sync::LockFactory;
use serde::Deserialize;
use spin::Mutex;

use super::{Actor, ActorContext, ActorRef, ActorSystem, ChannelBoundary, Executor, Message, Props};
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::deploy::Deployer;
use crate::kernel::actor::deploy::DeploymentSection;
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::dispatch_settings::MailboxDefinition;
use crate::kernel::actor::dispatch_settings::MailboxKind;
use crate::kernel::actor::dispatch_settings::MailboxRequirement;
use crate::kernel::actor::dispatch_settings::MailboxSemantics;
use crate::kernel::actor::dispatch_settings::DEFAULT_MAILBOX_ID;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::GuardianSupervisorStrategy;
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::BehaviorStack;
use crate::kernel::actor::Identify;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::dispatch::message_queue::MessageQueueFactory;
use crate::kernel::executor::CellLocalState;
use crate::kernel::routing::management::AdjustPoolSize;
use crate::kernel::routing::management::GetRoutees;
use crate::kernel::routing::management::Routees;
use crate::kernel::routing::router_config::GroupRouterConfig;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::sync::Arc;

use crate::kernel::actor::dispatch_settings::PushTimeout;
use crate::kernel::actor::supervision::ActorError;
use core::iter;
use core::mem;
const TRACES: &str = include_str!("../../../../bundle/tests/fixtures/router_mailbox_selection.json");
const HEAD: &str = "head-dispatcher";
const ROUTEE: &str = "routee-dispatcher";
const THROWING: &str = "throwing-mailbox";

/// A queue factory that throws, as a `MailboxType.create` may.
pub(super) struct ThrowingQueues;

impl MessageQueueFactory for ThrowingQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    panic!("the routee's queue factory throws")
  }
}

struct MailboxProbe<const NEEDS_CONTROL: bool>;

impl<const NEEDS_CONTROL: bool> Actor for MailboxProbe<NEEDS_CONTROL> {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    NEEDS_CONTROL.then_some(MailboxRequirement::ControlAware)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<GetRoutees>() {
      let sender = context.sender();
      context.tell(&sender, Routees::new(Vec::new()));
    };
    Ok(())
  }
}

/// A parent that stops a child that fails, as the user guardian of the
/// replay does, so that a failed router head is seen closed.
struct StoppingParent;

impl Actor for StoppingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::stopping_strategy()
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Input {
  name: String,
  pool: bool,
  mailbox: String,
  head_needs_control: bool,
  routee_dispatcher_needs_control: bool,
  routee_actor_needs_control: bool,
  instances: usize,
  routee_deployment: bool,
  routee_queue_throws: bool,
  grow: bool,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct MailboxObservation {
  mailbox_capacity: usize,
  stash_capacity: usize,
  delivered: Vec<String>,
}

impl Input {
  fn settings(&self) -> DispatchSettings {
    let mut settings = DispatchSettings::new();
    let shared_capacity = MailboxDefinition::bounded(2, 19);
    settings
      .define_dispatcher(HEAD, MailboxDefinition::bounded(3, 5))
      .set_dispatcher_mailbox_kind(HEAD, MailboxKind::Bounded)
      .define_dispatcher(ROUTEE, MailboxDefinition::bounded(4, 7))
      .set_dispatcher_mailbox_kind(ROUTEE, MailboxKind::BoundedControlAware)
      .define_mailbox("bounded", shared_capacity)
      .set_mailbox_kind("bounded", MailboxKind::Bounded)
      .define_mailbox("bounded-control", shared_capacity)
      .set_mailbox_kind("bounded-control", MailboxKind::BoundedControlAware)
      .define_mailbox("control-fallback", MailboxDefinition::new(shared_capacity.mailbox_capacity, None))
      .set_mailbox_kind("control-fallback", MailboxKind::BoundedControlAware)
      .define_mailbox(DEFAULT_MAILBOX_ID, MailboxDefinition::bounded(2, 29).with_push_timeout(PushTimeout::ZERO))
      .set_mailbox_kind(DEFAULT_MAILBOX_ID, MailboxKind::BoundedControlAware)
      .set_mailbox_kind(THROWING, MailboxKind::Custom(Arc::new(ThrowingQueues), MailboxSemantics::Unbounded));
    if self.head_needs_control {
      settings
        .set_dispatcher_mailbox_kind(HEAD, MailboxKind::BoundedControlAware)
        .set_dispatcher_mailbox_requirement(HEAD, MailboxSemantics::BoundedControlAware.into());
    }
    if self.routee_dispatcher_needs_control {
      settings.set_dispatcher_mailbox_requirement(ROUTEE, MailboxSemantics::BoundedControlAware.into());
    }
    settings
  }

  /// The routees of `router` are `/router/$N` at the top level and
  /// `/$parent/router/$N` under the replay's parent.
  fn deployer(&self) -> Deployer {
    let section = DeploymentSection {
      dispatcher: DeploySetting::Given(if self.routee_deployment { "absent" } else { "" }.to_string()),
      mailbox: DeploySetting::Given(if self.routee_queue_throws { THROWING } else { "" }.to_string()),
      ..DeploymentSection::empty()
    };
    let deployed = self.routee_deployment || self.routee_queue_throws;
    let sections = ["/router/*", "/*/router/*"].map(|path| (path.to_string(), section.clone()));
    Deployer::from_sections(if deployed { sections.to_vec() } else { Vec::new() })
      .expect("the routee deployments are valid")
  }

  fn props(&self) -> Props {
    let props = if self.routee_actor_needs_control {
      Props::new(|| MailboxProbe::<true>)
    } else {
      Props::new(|| MailboxProbe::<false>)
    };
    let props = props.with_dispatcher(ROUTEE);
    let props = match self.mailbox.as_str() {
      | "" => props,
      | "default" => props.with_mailbox(DEFAULT_MAILBOX_ID),
      | mailbox => props.with_mailbox(mailbox),
    };
    if self.pool {
      props.with_router(RouterConfig::new(PoolKind::RoundRobin, self.instances).with_router_dispatcher(HEAD))
    } else {
      props.with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, Vec::new()).with_router_dispatcher(HEAD))
    }
  }

  fn replay(&self, parent_context: bool) -> (Vec<MailboxObservation>, String) {
    let setup = ActorSystemSetup::empty()
      .with_setup(self.settings())
      .with_setup(self.deployer())
      .with_setup(GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy));
    let mut system = ActorSystem::with_setup("RouterMailboxSelection", Arc::new(ChannelBoundary::new()), setup);
    Executor::lend(system.executor_for_test(), |executor| {
      executor.register_control_message(TypeId::of::<GetRoutees>());
    });
    let parent = parent_context.then(|| system.actor_of(Props::new(|| StoppingParent)));
    system.run_until_idle();
    match spawn(&mut system, parent.as_ref(), self.props()) {
      | Ok(head) => {
        system.run_until_idle();
        // A top-level pool whose routee is refused is attached and then fails
        // the user guardian when it starts, which shuts the system down
        // (#1205); no pool is left, as for a child pool that is refused.
        if parent.is_none() && system.is_terminated() {
          return (Vec::new(), String::new());
        }
        let observed = observe_mailboxes(&mut system, &head);
        let growth = if self.grow { grow(&mut system, &head) } else { String::new() };
        (observed, growth)
      },
      | Err(ActorCreationError::Configuration(_)) => {
        assert!(spawn(&mut system, parent.as_ref(), Props::empty()).is_ok(), "{}", self.name);
        (Vec::new(), String::new())
      },
      | Err(error) => panic!("{}: {error}", self.name),
    }
  }
}

/// Grows the pool `head` by one routee and names what that left.
fn grow(system: &mut ActorSystem, head: &ActorRef) -> String {
  let children =
    |system: &ActorSystem| Executor::lend(system.executor_for_test(), |executor| executor.children_of(head));
  let before = children(system).len();
  head.tell(AdjustPoolSize::new(1), system.dead_letters());
  system.run_until_idle();
  let growth = if head.mailbox_is_closed() {
    "head-failed"
  } else if children(system).len() > before {
    "added"
  } else {
    "unchanged"
  };
  String::from(growth)
}

fn spawn(system: &mut ActorSystem, parent: Option<&ActorRef>, props: Props) -> Result<ActorRef, ActorCreationError> {
  match parent {
    | None => system.actor_of_named(props, "router"),
    | Some(parent) => Executor::lend(system.executor_for_test(), |executor| {
      let mut stack = BehaviorStack::new();
      let mut local = CellLocalState::unlimited();
      ActorContext::new(parent, parent.clone(), executor, &mut stack, &mut local).actor_of(props, "router")
    }),
  }
}

fn observe_mailboxes(system: &mut ActorSystem, head: &ActorRef) -> Vec<MailboxObservation> {
  system.run_until_idle();
  let routees = Executor::lend(system.executor_for_test(), |executor| executor.children_of(head));
  let delivered = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&delivered);
  let probe = system.function_ref("mailbox-replies", move |_, message| {
    if message.is::<Routees>() {
      sink.lock().push(String::from("control"));
    } else if let Some(reply) = message.downcast_ref::<ActorIdentity>().filter(|reply| reply.actor_ref().is_some()) {
      sink.lock().push(String::from(*reply.correlation_id().downcast_ref::<&'static str>().unwrap()));
    }
  });
  iter::once(head.clone())
    .chain(routees)
    .map(|actor| {
      let (capacity, stash) = Executor::lend(system.executor_for_test(), |executor| executor.capacities_of(&actor));
      actor.tell(Identify::new("first"), probe.clone());
      actor.tell(GetRoutees, probe.clone());
      actor.tell(Identify::new("last"), probe.clone());
      system.run_until_idle();
      MailboxObservation {
        mailbox_capacity: capacity.bound().unwrap_or_default(),
        stash_capacity: stash.bound().unwrap_or_default(),
        delivered: mem::take(&mut *delivered.lock()),
      }
    })
    .collect()
}

#[derive(Deserialize)]
struct Step {
  input: Input,
  observed: Vec<MailboxObservation>,
  growth: String,
}

impl Step {
  fn expected(&self) -> (&[MailboxObservation], &str) {
    (&self.observed, &self.growth)
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  fixed: Vec<Step>,
  without_head_mailbox: Step,
  without_head_check: Step,
  without_routee_dispatcher_check: Step,
  without_routee_actor_check: Step,
  with_refused_routee_dropped: Step,
  with_growth_refusal_ignored: Step,
  with_refused_routee_queue_unwound: Step,
}

fn traces() -> Traces {
  itf::from_str(TRACES).expect("decode the router mailbox selection traces")
}

#[test]
fn router_mailboxes_match_the_quint_trace() {
  for step in traces().fixed {
    for parent_context in [false, true] {
      let (observed, growth) = step.input.replay(parent_context);
      assert_eq!(
        (observed.as_slice(), growth.as_str()),
        step.expected(),
        "{} (parent_context={parent_context})",
        step.input.name
      );
    }
  }
}

#[test]
fn router_mailboxes_reject_the_quint_counterexamples() {
  let trace = traces();
  for step in [
    trace.without_head_mailbox,
    trace.without_head_check,
    trace.without_routee_dispatcher_check,
    trace.without_routee_actor_check,
    trace.with_refused_routee_dropped,
    trace.with_growth_refusal_ignored,
    trace.with_refused_routee_queue_unwound,
  ] {
    for parent_context in [false, true] {
      let (observed, growth) = step.input.replay(parent_context);
      assert_ne!(
        (observed.as_slice(), growth.as_str()),
        step.expected(),
        "{} (parent_context={parent_context})",
        step.input.name
      );
    }
  }
}
