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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Router head actor, pool/group router spawning, initial resize, and router
//! configuration verification for [`SharedTables`].

use core::time::Duration;

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_kernel_domain::routing::effective_pool_size_change;

use super::{
  child_names::ChildNames,
  dispatcher_mailbox::{BuiltMailbox, DispatcherLookup},
  executor_value::SharedTables,
  spawn::{Draft, NewActor, SpawnOrigin},
};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref::ActorRefKind;
use crate::kernel::actor::deploy::GroupKind;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::error::ConfigurationException;
use crate::kernel::actor::scheduler::{ScheduleError, TaskExecutor};
use crate::kernel::actor::supervision::SupervisorStrategy;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::actor::Terminated;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use crate::kernel::message::Message;
use crate::kernel::routing::consistent_hashing::ConsistentHashMapping;
use crate::kernel::routing::consistent_hashing::ConsistentHashingRoutingLogic;
use crate::kernel::routing::management::AddRoutee;
use crate::kernel::routing::management::AdjustPoolSize;
use crate::kernel::routing::management::GetRoutees;
use crate::kernel::routing::management::RemoveRoutee;
use crate::kernel::routing::management::Routees;
use crate::kernel::routing::routed_endpoint::Resize;
use crate::kernel::routing::routed_endpoint::RoutedEndpoint;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::scatter_gather::ScatterGatherFirstCompletedRoutingLogic;
use crate::kernel::routing::tail_chopping::{DispatchedTailChoppingRoutingLogic, TailChoppingRoutingLogic};
use crate::kernel::routing::BalancingRoutingLogic;
use crate::kernel::routing::BroadcastRoutingLogic;
use crate::kernel::routing::RandomRoutingLogic;
use crate::kernel::routing::RoundRobinRoutingLogic;
use crate::kernel::routing::Routee;
use crate::kernel::routing::Router;
use crate::kernel::routing::RoutingLogic;
use crate::kernel::routing::SmallestMailboxRoutingLogic;
use crate::kernel::sync::Arc;

mod router_part_failure;
use router_part_failure::RouterPartFailure;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::Actor;
use alloc::format;

#[cfg(test)]
#[path = "routing_test.rs"]
mod tests;

/// Mode of a [`RouterHeadActor`]: pool routers own child routees and handle
/// `AdjustPoolSize`; group routers reference external routees by selection.
enum RouterHeadMode {
  Pool { routee_props: Box<Props>, strategy: SupervisorStrategy },
  Group,
}

impl RouterHeadMode {
  /// Returns the strategy the head applies to its children.
  ///
  /// A pool supervises its routees with the pool's strategy, as
  /// `RouterPoolActor` does with `Pool.supervisorStrategy`; unset, it is
  /// `Pool.defaultSupervisorStrategy`, which escalates every failure of a
  /// routee to the router's parent. A group has no child routees and keeps
  /// the actor's default, as `RouterActor` does.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    match self {
      | Self::Pool { strategy, .. } => strategy.clone(),
      | Self::Group => SupervisorStrategy::default_strategy(),
    }
  }
}

pub(super) struct PoolRoutees {
  endpoint: Arc<RoutedEndpoint>,
  routees: Vec<PreparedRoutee>,
  /// The recipe of the routees the initial resize adds.
  routee_props: Box<Props>,
  /// The problem a resizer that throws in the initial resize refuses the
  /// pool with (`ActorRefProvider.scala:759-761`).
  problem: String,
}

impl PoolRoutees {
  /// Closes the mailboxes of routees whose head never starts. A mailbox that never
  /// reached the table lets its own executor go here, as a pinned routee's does when
  /// it closes (#256).
  pub(super) fn abandon(self) {
    for routee in self.routees {
      routee.abandon();
    }
  }
}

/// The first routees of a pool whose head waits for its parent's `Supervise`.
pub(super) enum DeferredPool {
  /// Prepared before the head was registered, as for a child the
  /// parent's `context.actorOf` creates, with a plan to retry on `Restart`.
  Prepared(PoolRoutees, Box<PoolPlan>),
  /// Prepared when the user guardian starts the head, as Pekko's
  /// `RoutedActorCell.start` creates them inside `point`
  /// (`routing/RoutedActorCell.scala:114-128`).
  OnSupervise(Box<PoolPlan>),
  /// Kept after a deferred pool's initial resize failed so that a parent's
  /// `Restart` decision retries pool initialization after the failed attempt's
  /// children have stopped.
  Retry(Box<PoolPlan>),
}

impl DeferredPool {
  /// Gives up what a head that never starts has waiting.
  pub(super) fn abandon(self) {
    if let Self::Prepared(routees, _) = self {
      routees.abandon();
    }
  }
}

/// What the user guardian needs to prepare the first routees of an
/// attached pool.
#[derive(Clone)]
pub(super) struct PoolPlan {
  pub(super) endpoint: Arc<RoutedEndpoint>,
  props: Props,
  head_dispatcher: String,
  routee_props: Props,
  count: usize,
}

/// A first routee of a pool whose deployed props were verified and whose
/// mailbox was built before the head was registered.
struct PreparedRoutee {
  path: ActorPath,
  props: Props,
  mailbox: BuiltMailbox,
}

impl PreparedRoutee {
  /// Closes a prepared routee's mailbox before it enters the actor table,
  /// releasing any dedicated executor such as a pinned dispatcher (#256, #2883).
  fn abandon(self) {
    drop(self.mailbox.1.close());
  }
}

/// How long a removed child routee keeps receiving before its [`PoisonPill`].
///
/// Mirrors the `100.milliseconds` of `RoutedActorCell.stopIfChild`.
const ROUTEE_STOP_DELAY: Duration = Duration::from_millis(100);

/// Schedules [`PoisonPill`] for `routee` after [`ROUTEE_STOP_DELAY`], only
/// when it is a direct child of the router head actor.
///
/// Mirrors `RoutedActorCell.stopIfChild` (`routing/RoutedActorCell.scala:101-112`):
/// the delay gives messages already on their way a chance to reach the
/// routee's mailbox before the `PoisonPill`, best effort.
fn stop_if_child(context: &ActorContext<'_>, routee: &Routee) -> Result<(), ScheduleError> {
  if let Routee::ActorRef(actor_ref) = routee {
    if context.child(actor_ref.path().name()).as_ref() == Some(actor_ref) {
      let scheduler = context.scheduler();
      let executor = context.task_executor();
      let no_sender = actor_ref.no_sender();
      scheduler
        .schedule_once_message(ROUTEE_STOP_DELAY, actor_ref.clone(), Message::new(PoisonPill), no_sender, executor)
        .map(drop)?;
    }
  }
  Ok(())
}

/// Stops the head once its routees are gone, unless the pool has a resizer.
///
/// Mirrors `RouterActor.stopIfAllRouteesRemoved` with
/// `Pool.stopRouterWhenAllRouteesRemoved`, which is `resizer.isEmpty`.
fn stop_if_all_routees_removed(context: &mut ActorContext<'_>, routed: &RoutedEndpoint, empty: bool) {
  if empty && routed.resizable().is_none() {
    let self_ref = context.self_ref();
    context.stop(&self_ref);
  }
}

/// Adds `change` new routees to a pool, or removes the last `-change` of them
/// and stops those that are its children.
///
/// Mirrors the body of `ResizablePoolCell.resize` and of `AdjustPoolSize` in
/// `RouterPoolActor` and `ResizablePoolActor`: `addRoutees` with new routees,
/// or `removeRoutees(abandon, stopChild = true)`, which drops every routee
/// equal to an abandoned one.
fn change_pool_size(
  context: &mut ActorContext<'_>,
  routed: &RoutedEndpoint,
  routee_props: &Props,
  change: i32,
) -> Result<(), ScheduleError> {
  if change > 0 {
    let added = (0..change)
      .map(|_| {
        let child = context.spawn_pool_routee(Props::clone(routee_props));
        context.watch(&child);
        Routee::ActorRef(child)
      })
      .collect();
    routed.add_routees(added);
  } else if change < 0 {
    let current = routed.routees();
    let abandon = RoutedEndpoint::abandoned(&current, change);
    routed.remove_routees(abandon);
    for routee in abandon {
      if let Routee::ActorRef(actor_ref) = routee {
        context.unwatch(actor_ref);
      }
    }
    for routee in abandon {
      stop_if_child(context, routee)?;
    }
  }
  Ok(())
}

/// The head actor of a pool or group router.
///
/// Mirrors `org.apache.pekko.routing.RouterActor` and `RouterPoolActor`:
/// handles `GetRoutees`, `AddRoutee`, `RemoveRoutee`, `AdjustPoolSize` (pool
/// only), and `Terminated`, stops itself once all routees have been removed,
/// preserves children across restarts, and reports unknown head messages as
/// unhandled.
struct RouterHeadActor {
  routed: Option<Arc<RoutedEndpoint>>,
  mode: RouterHeadMode,
}

impl Actor for RouterHeadActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(routed) = &self.routed {
      if message.is::<GetRoutees>() {
        let sender = context.sender();
        context.tell(&sender, Routees::new(routed.routees()));
        return Ok(());
      }
      if let Some(add) = message.downcast_ref::<AddRoutee>() {
        let routee = add.routee().clone();
        if let Routee::ActorRef(actor_ref) = &routee {
          context.watch(actor_ref);
        }
        routed.add_routee(routee);
        return Ok(());
      }
      if let Some(remove) = message.downcast_ref::<RemoveRoutee>() {
        let routee = remove.routee().clone();
        if let Routee::ActorRef(actor_ref) = &routee {
          context.unwatch(actor_ref);
        }
        let empty = routed.remove_routee(&routee);
        stop_if_child(context, &routee)?;
        stop_if_all_routees_removed(context, routed, empty);
        return Ok(());
      }
      if let Some(terminated) = message.downcast_ref::<Terminated>() {
        let removed = Routee::ActorRef(terminated.target().clone());
        let empty = routed.remove_routee(&removed);
        stop_if_all_routees_removed(context, routed, empty);
        return Ok(());
      }
      if let (Some(pool), RouterHeadMode::Pool { routee_props, .. }) = (routed.resizable(), &self.mode) {
        if message.is::<Resize>() {
          pool
            .resize_in_progress(|resizer| {
              let current = routed.routees();
              pool.try_report_message_count(&current)?;
              let requested = resizer.resize(&current)?;
              change_pool_size(context, routed, routee_props, requested)?;
              Ok::<(), ActorError>(())
            })
            .transpose()?;
          return Ok(());
        }
        if let Some(adjust) = message.downcast_ref::<AdjustPoolSize>() {
          let current_size = i32::try_from(routed.routees().len()).unwrap_or(i32::MAX);
          let clamped = pool.resizer().clamp(current_size.wrapping_add(adjust.change()));
          change_pool_size(context, routed, routee_props, clamped.wrapping_sub(current_size))?;
          return Ok(());
        }
      }
      if let (Some(adjust), RouterHeadMode::Pool { routee_props, .. }) =
        (message.downcast_ref::<AdjustPoolSize>(), &self.mode)
      {
        let current_size = i32::try_from(routed.routees().len()).unwrap_or(i32::MAX);
        let change = effective_pool_size_change(current_size, adjust.change());
        change_pool_size(context, routed, routee_props, change)?;
        return Ok(());
      }
      if !RoutedEndpoint::is_management_message(&message) {
        return routed.route_buffered_message(&context.self_ref(), message, context.sender());
      }
    }
    context.unhandled(message);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(routed) = &self.routed {
      routed.set_routees(Vec::new());
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.mode.supervisor_strategy()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Builds the [`RoutingLogic`] for a pool router.
fn routing_logic_for_pool(
  pool: &PoolKind,
  hash_mapping: Option<&ConsistentHashMapping>,
  router_context: impl FnOnce() -> Option<Arc<dyn TaskExecutor>>,
) -> Arc<dyn RoutingLogic> {
  match pool {
    | PoolKind::Broadcast => Arc::from(Box::new(BroadcastRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | PoolKind::RoundRobin => Arc::from(Box::new(RoundRobinRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | PoolKind::Random => Arc::from(Box::new(RandomRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | PoolKind::SmallestMailbox => Arc::from(Box::new(SmallestMailboxRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | PoolKind::ScatterGatherFirstCompleted { within } => {
      Arc::from(Box::new(ScatterGatherFirstCompletedRoutingLogic::new(*within)) as Box<dyn RoutingLogic>)
    },
    | PoolKind::Balancing => Arc::from(Box::new(BalancingRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | PoolKind::ConsistentHashing { virtual_nodes_factor } => {
      let mapping = hash_mapping.cloned().unwrap_or_else(ConsistentHashMapping::empty);
      Arc::from(Box::new(ConsistentHashingRoutingLogic::new(*virtual_nodes_factor, mapping)) as Box<dyn RoutingLogic>)
    },
    | PoolKind::TailChopping { within, interval } => tail_chopping_logic(*within, *interval, router_context()),
  }
}

/// Builds the logic of a tail-chopping router whose dispatcher is `context`.
fn tail_chopping_logic(
  within: Duration,
  interval: Duration,
  context: Option<Arc<dyn TaskExecutor>>,
) -> Arc<dyn RoutingLogic> {
  let logic = TailChoppingRoutingLogic::new(within, interval);
  match context {
    | Some(context) => {
      Arc::from(Box::new(DispatchedTailChoppingRoutingLogic::new(logic, context)) as Box<dyn RoutingLogic>)
    },
    | None => Arc::from(Box::new(logic) as Box<dyn RoutingLogic>),
  }
}

/// Builds the [`RoutingLogic`] for a group router.
fn routing_logic_for_group(
  kind: &GroupKind,
  hash_mapping: Option<&ConsistentHashMapping>,
  router_context: impl FnOnce() -> Option<Arc<dyn TaskExecutor>>,
) -> Arc<dyn RoutingLogic> {
  match kind {
    | GroupKind::Broadcast => Arc::from(Box::new(BroadcastRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | GroupKind::RoundRobin => Arc::from(Box::new(RoundRobinRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | GroupKind::Random => Arc::from(Box::new(RandomRoutingLogic::new()) as Box<dyn RoutingLogic>),
    | GroupKind::ScatterGatherFirstCompleted { within } => {
      Arc::from(Box::new(ScatterGatherFirstCompletedRoutingLogic::new(*within)) as Box<dyn RoutingLogic>)
    },
    | GroupKind::TailChopping { within, interval } => tail_chopping_logic(*within, *interval, router_context()),
    | GroupKind::ConsistentHashing { virtual_nodes_factor } => {
      let mapping = hash_mapping.cloned().unwrap_or_else(ConsistentHashMapping::empty);
      Arc::from(Box::new(ConsistentHashingRoutingLogic::new(*virtual_nodes_factor, mapping)) as Box<dyn RoutingLogic>)
    },
  }
}

impl SharedTables {
  /// Looks up the execution context of a router whose head runs on
  /// `dispatcher`, once for the router (`TailChopping.scala:202-204, 296-298`).
  /// None stands for the default one, also when the dispatcher has no threads.
  fn router_context(&self, dispatcher: Option<&str>) -> Option<Arc<dyn TaskExecutor>> {
    dispatcher.and_then(|id| self.execution_context_of(id).ok())
  }

  /// Builds the message of the router branch of
  /// `ActorRefProvider.scala:754-761` for a creation at `path`.
  pub(super) fn router_problem(path: &ActorPath, head: Option<&str>, routee: Option<&str>, mailbox: &str) -> String {
    let head = Self::effective_dispatcher(head);
    let routee = Self::effective_dispatcher(routee);
    format!(
      "configuration problem while creating [{path}] with router dispatcher [{head}] and mailbox [{mailbox}] and routee dispatcher [{routee}] and mailbox [{mailbox}]"
    )
  }

  /// Builds the message of `ActorRefProvider.scala:759-761` for a queue
  /// factory that threw while creating the router at `path` from `props`.
  pub(super) fn router_queue_problem(path: &ActorPath, props: &Props) -> String {
    let head = props
      .router()
      .map(|router| router.router_dispatcher.as_deref())
      .or_else(|| props.group_router().map(|group| group.router_dispatcher.as_deref()))
      .flatten();
    Self::router_problem(path, head, props.dispatcher(), Self::effective_mailbox(props.mailbox()))
  }

  /// Builds the refusal of a router taken from a deployment that names
  /// none: `FromConfig.verifyConfig`'s exception, wrapped as the router
  /// branch of `ActorRefProvider.scala:754-759` wraps it.
  pub(super) fn missing_router_configuration(
    path: &ActorPath,
    head: Option<&str>,
    routee: Option<&str>,
    mailbox: &str,
  ) -> ConfigurationException {
    ConfigurationException::with_source(
      Self::router_problem(path, head, routee, mailbox),
      ConfigurationException::new(format!(
        "Configuration missing for router [{path}] in 'pekko.actor.deployment' section."
      )),
    )
  }

  /// Spawns one routee of the pool `head`: the deployment registered for
  /// the routee's path overrides `props`, and a refused configuration fails
  /// the head.
  pub(crate) fn spawn_pool_routee(&self, head: &ActorRef, props: Props) -> ActorRef {
    self.try_spawn_pool_routee(head, props).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Starts a routee of the pool `head`, or returns the configuration or
  /// dispatch error that refuses it.
  fn try_spawn_pool_routee(&self, head: &ActorRef, props: Props) -> Result<ActorRef, ActorCreationError> {
    let drafted = self.draft_unnamed_child(head, props, Some(SupervisorStrategy::default_strategy()));
    let created =
      drafted.and_then(|(draft, strategy)| self.spawn_child_at(head, draft, strategy, SpawnOrigin::Inherited, false));
    match created {
      | Ok(routee) => Ok(routee),
      | Err(error @ (ActorCreationError::Configuration(_) | ActorCreationError::RejectedExecution(_))) => Err(error),
      | Err(error) => panic!("spawn cannot conflict on child name: {error:?}"),
    }
  }

  /// Starts the actor `draft` describes: a router with its routees, or a plain
  /// actor.
  pub(super) fn try_spawn_router(
    &self,
    draft: Draft,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    recheck_parent: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    let head = if let Some(group_config) = draft.props.group_router() {
      let head_dispatcher =
        group_config.router_dispatcher.clone().unwrap_or_else(|| String::from(DEFAULT_DISPATCHER_ID));
      let dispatcher = group_config.router_dispatcher.as_deref();
      let logic =
        routing_logic_for_group(&group_config.kind, group_config.hash_mapping(), || self.router_context(dispatcher));
      let router = Router::new(logic, Vec::new());
      Some((head_dispatcher, router, group_config.paths.clone()))
    } else if let Some(custom) = draft.props.custom_router() {
      // The original creates the router in `RoutedActorCell.start`, inside the
      // `try` of `ActorRefProvider.scala:745-762`, so a failure refuses the creation.
      let router = match ActorError::catch(|| custom.create_router()) {
        | Ok(router) => router,
        | Err(payload) => {
          return Err(Self::refuse_queue(Self::router_queue_problem(draft.name.path(), &draft.props), payload).into());
        },
      };
      Some((String::from(DEFAULT_DISPATCHER_ID), router, Vec::new()))
    } else {
      None
    };
    if let Some((head_dispatcher, router, paths)) = head {
      let Draft { name, props, mailbox: plan } = draft;
      let path = name.path().clone();
      let head_dispatcher = head_dispatcher.as_str();
      let (setup, mailbox) = match self.build_spawn_mailbox(plan, origin) {
        | Ok(built) => built,
        | Err(payload) => return Err(Self::refuse_queue(Self::router_queue_problem(&path, &props), payload).into()),
      };
      let routed = Arc::new(RoutedEndpoint::new(Arc::clone(&mailbox), router, self.dead_letters()));
      let head_props = props.for_router_head(head_dispatcher, {
        let routed = Arc::clone(&routed);
        move || RouterHeadActor { routed: Some(Arc::clone(&routed)), mode: RouterHeadMode::Group }
      });
      let head_props = Self::head_failing_with_queue(head_props, &mailbox);
      let head_ref =
        ActorRef::for_routed(self.spawn_actor_id(&path), path, Arc::clone(&routed)).with_kind(ActorRefKind::RouterHead);
      // The head has its routees before it starts (`routing/RoutedActorCell.scala:114-128`), which its
      // parent may do before this creation goes on.
      let group_routees = paths
        .iter()
        .map(|path_str| Routee::ActorSelection(self.actor_selection_from_string(&head_ref, path_str)))
        .collect();
      routed.add_routees(group_routees);
      let parent_for_cleanup = parent.clone();
      let head_ref_for_abort = head_ref.clone();
      let head = NewActor::new(name, head_ref, ActorRefKind::RouterHead, head_props, (setup, mailbox));
      let installed = RouterPartFailure::of(|| self.install_actor(head, parent, strategy, origin, recheck_parent));
      return installed.map_err(|failure| {
        // A routee may hold the head, which holds its routees.
        routed.set_routees(Vec::new());
        match failure {
          | RouterPartFailure::Thrown(payload) => {
            self.abort_rejected_router_head(&head_ref_for_abort, parent_for_cleanup.as_ref());
            let problem = Self::router_queue_problem(&head_ref_for_abort.path(), &props);
            Self::refuse_queue(problem, payload).into()
          },
          | RouterPartFailure::Refused(error) => error,
        }
      });
    }

    let Some(router_config) = draft.props.router().cloned() else {
      let kind = if parent.is_none() || parent.as_ref() == self.builtin_user_guardian() {
        ActorRefKind::TopLevel
      } else {
        ActorRefKind::Child
      };
      return self.try_spawn_at(draft, parent, strategy, origin, kind, recheck_parent);
    };
    let Draft { name, props, mailbox: plan } = draft;
    let path = name.path().clone();
    let head_dispatcher = router_config.router_dispatcher.as_deref().unwrap_or(DEFAULT_DISPATCHER_ID);
    let routee_props = if matches!(router_config.pool, PoolKind::Balancing) {
      let dispatcher_id = self.ensure_balancing_pool_dispatcher(&path);
      props.without_router().with_dispatcher(&dispatcher_id)
    } else {
      router_config.enrich_with_pool_dispatcher(props.without_router(), &path)
    };
    let routee_strategy = router_config.routee_supervisor_strategy();
    let logic = routing_logic_for_pool(&router_config.pool, router_config.hash_mapping(), || {
      self.router_context(router_config.router_dispatcher.as_deref())
    });
    let (setup, mailbox) = match self.build_spawn_mailbox(plan, origin) {
      | Ok(built) => built,
      | Err(payload) => return Err(Self::refuse_queue(Self::router_queue_problem(&path, &props), payload).into()),
    };
    let routees = if origin.is_attached() {
      Vec::new()
    } else {
      match self.prepare_pool_routees(&path, &props, head_dispatcher, &routee_props, router_config.nr_of_instances) {
        | Ok(routees) => routees,
        | Err(error) => {
          drop(mailbox.close());
          return Err(error.into());
        },
      }
    };
    let endpoint = RoutedEndpoint::new(Arc::clone(&mailbox), Router::new(logic, Vec::new()), self.dead_letters());
    let routed = match router_config.shared_resizer() {
      | Some(resizer) => endpoint.with_resizer(Arc::clone(resizer)),
      | None => endpoint,
    };
    let routed = Arc::new(routed);
    // The head's entry takes these numbers when it is registered, so a
    // routee it adds later goes on after the first ones, including those an
    // attached pool creates in the user guardian's turn.
    let first_routees = if origin.is_attached() { router_config.nr_of_instances } else { routees.len() };
    let first = PoolRoutees {
      endpoint: Arc::clone(&routed),
      routees,
      routee_props: Box::new(routee_props.clone()),
      problem: Self::router_queue_problem(&path, &props),
    };
    // A parent that starts the head later finds the routees in the head's entry.
    let (waiting, first) = if origin.is_deferred() {
      let plan = Box::new(PoolPlan {
        endpoint: Arc::clone(&routed),
        props: props.clone(),
        head_dispatcher: head_dispatcher.to_string(),
        routee_props: routee_props.clone(),
        count: router_config.nr_of_instances,
      });
      let is_attached = origin.is_attached();
      (Some(if is_attached { DeferredPool::OnSupervise(plan) } else { DeferredPool::Prepared(first, plan) }), None)
    } else {
      (None, Some(first))
    };
    let head_props = props.for_router_head(head_dispatcher, {
      let routed = Arc::clone(&routed);
      move || RouterHeadActor {
        routed: Some(Arc::clone(&routed)),
        mode: RouterHeadMode::Pool { routee_props: Box::new(routee_props.clone()), strategy: routee_strategy.clone() },
      }
    });
    let head_props = Self::head_failing_with_queue(head_props, &mailbox);
    let head_ref =
      ActorRef::for_routed(self.spawn_actor_id(&path), path, Arc::clone(&routed)).with_kind(ActorRefKind::RouterHead);
    let parent_for_cleanup = parent.clone();
    let head_ref_for_abort = head_ref.clone();
    let head_mailbox = Arc::clone(&mailbox);
    let has_sync_pool = first.is_some();
    let head = NewActor::new(name, head_ref, ActorRefKind::RouterHead, head_props, (setup, mailbox))
      .with_pool(waiting)
      .with_child_names_after(first_routees);
    let head_ref = match self.install_actor_with_start(head, parent, strategy, origin, recheck_parent, !has_sync_pool) {
      | Ok(head_ref) => head_ref,
      | Err(error) => {
        if let Some(first) = first {
          first.abandon();
        }
        if let ActorCreationError::RejectedExecution(rejected) = error {
          self.abort_rejected_router_head(&head_ref_for_abort, parent_for_cleanup.as_ref());
          let problem = Self::router_queue_problem(&head_ref_for_abort.path(), &props);
          return Err(Self::refuse_queue(problem, Box::new(rejected)).into());
        }
        return Err(error);
      },
    };
    if let Some(first) = first {
      // `RoutedActorCell.start` starts the initial routees and runs
      // `preSuperStart` before `super.start()` schedules the head
      // (`RoutedActorCell.scala:114-130`, `RepointableActorRef.scala:129-131`, #2651).
      let (endpoint, problem) = match self.start_pool_routees_holding(&head_ref, first) {
        | Ok(started) => started,
        | Err(error) => {
          self.free_failed_router_name(parent_for_cleanup.as_ref(), &head_ref);
          self.abort_rejected_router_head(&head_ref, parent_for_cleanup.as_ref());
          return Err(error.into());
        },
      };
      match RouterPartFailure::of(|| Self::start_installed_actor(&head_mailbox)) {
        | Ok(()) => {},
        | Err(RouterPartFailure::Thrown(payload)) => {
          // `RoutedActorCell.start` does not stop routees when `super.start()`
          // throws (`RoutedActorCell.scala:114-130`, #2651).
          self.abort_rejected_router_head_keeping_routees(&head_ref, parent_for_cleanup.as_ref());
          endpoint.return_held_to_head();
          let problem = Self::router_queue_problem(&head_ref.path(), &props);
          return Err(Self::refuse_queue(problem, payload).into());
        },
        | Err(RouterPartFailure::Refused(error)) => {
          self.free_failed_router_name(parent_for_cleanup.as_ref(), &head_ref);
          self.abort_rejected_router_head(&head_ref, parent_for_cleanup.as_ref());
          endpoint.return_held_to_head();
          return Err(error);
        },
      }
      if let Err(error) = Self::finish_pool_routees_start(&head_ref, &endpoint, problem) {
        self.free_failed_router_name(parent_for_cleanup.as_ref(), &head_ref);
        self.abort_rejected_router_head(&head_ref, parent_for_cleanup.as_ref());
        return Err(error.into());
      }
    }
    Ok(head_ref)
  }

  /// Frees the name of a synchronously started router whose initial routees or
  /// held-message resize failed, before returning the `ConfigurationException`
  /// to the caller (`Children.scala:335-337`, `ActorRefProvider.scala:745-762`).
  fn free_failed_router_name(&self, parent: Option<&ActorRef>, head: &ActorRef) {
    let parent = parent.unwrap_or_else(|| self.user_guardian());
    self.child_ended_under(parent, head);
  }

  /// Dynamically registers `BalancingPool-<deployPath>` when not already
  /// present, reading `pekko.actor.deployment.<deployPath>.pool-dispatcher`
  /// (exact path) if configured or falling back to an empty config that
  /// inherits `default-dispatcher` (`Balancing.scala:119-143`).
  fn ensure_balancing_pool_dispatcher(&self, router_path: &ActorPath) -> String {
    let raw_deploy_path: String = router_path.elements().iter().skip(1).map(|element| format!("/{element}")).collect();
    let deploy_path = raw_deploy_path.replace(['$', '@', ':'], "_");
    let dispatcher_id = format!("BalancingPool-{deploy_path}");
    let deploy_config_path = format!("pekko.actor.deployment.{deploy_path}.pool-dispatcher");
    self.inner.with(|s| {
      if matches!(self.lookup_dispatcher_in(s, Some(&dispatcher_id)), DispatcherLookup::Undefined) {
        let settings = self.deployer.pool_dispatcher_settings(&deploy_config_path);
        s.dispatchers.register_balancing_dispatcher(dispatcher_id.clone(), settings);
      }
    });
    dispatcher_id
  }

  /// Names the first routees of a pool at `head_path`, lets the deployment
  /// for each routee's path override `routee_props`, verifies the result and
  /// builds the routee's mailbox, before the head is registered.
  ///
  /// The original creates the routees with the head's `context.actorOf`,
  /// which refuses a routee whose configuration does not verify or whose
  /// queue factory throws, and fails the router's creation with a
  /// `ConfigurationException` that names both the router's and the routees'
  /// configuration (`ActorRefProvider.scala:745-762`). The port refuses the
  /// pool before anything is registered.
  fn prepare_pool_routees(
    &self,
    head_path: &ActorPath,
    props: &Props,
    head_dispatcher: &str,
    routee_props: &Props,
    count: usize,
  ) -> Result<Vec<PreparedRoutee>, ConfigurationException> {
    let routees = (0_u64..).take(count).map(|number| {
      let path = head_path.child(ChildNames::child_name(number));
      let deployed =
        self.resolve_deployed_props_with_parent_dispatcher(routee_props.clone(), &path, Some(head_dispatcher));
      self
        .verify_configuration(&deployed, &path)
        .and_then(|plan| {
          self
            .build_mailbox(plan, false, false)
            .map_err(|payload| Self::refuse_queue(Self::queue_problem(&path, &deployed), payload))
        })
        .map(|mailbox| PreparedRoutee { path, props: deployed, mailbox })
        .map_err(|routee| {
          ConfigurationException::with_source(
            format!(
              "configuration problem while creating [{head_path}] with router dispatcher [{head_dispatcher}] and \
                 mailbox [{}] and routee dispatcher [{}] and mailbox [{}]",
              Self::effective_mailbox(props.mailbox()),
              Self::effective_dispatcher(routee_props.dispatcher()),
              Self::effective_mailbox(routee_props.mailbox()),
            ),
            routee,
          )
        })
    });
    let mut prepared = Vec::with_capacity(count);
    for routee in routees {
      match routee {
        | Ok(routee) => prepared.push(routee),
        | Err(error) => {
          // A mailbox that never reached the table lets its own executor go
          // here, as a pinned routee's does when it closes (#256).
          for routee in prepared {
            routee.abandon();
          }
          return Err(error);
        },
      }
    }
    Ok(prepared)
  }

  /// Starts the initial routees and runs the initial resize while keeping
  /// `endpoint` holding normal messages until [`finish_pool_routees_start`]
  /// runs after the head is scheduled (`RepointableActorRef.scala:129-131,
  /// 224-250`, #2652).
  pub(super) fn start_pool_routees_holding(
    &self,
    head: &ActorRef,
    pool: PoolRoutees,
  ) -> Result<(Arc<RoutedEndpoint>, String), ConfigurationException> {
    let endpoint = Arc::clone(&pool.endpoint);
    let problem = pool.problem.clone();
    endpoint.hold_until_started(head);
    if let Err(error) = self.start_held_pool_routees(head, pool) {
      endpoint.abandon_holding();
      return Err(error);
    }
    Ok((endpoint, problem))
  }

  /// Flushes messages held during pool startup once the router head has been
  /// scheduled (`RepointableActorRef.scala:129-131, 224-250`, #2652).
  pub(super) fn finish_pool_routees_start(
    head: &ActorRef,
    endpoint: &RoutedEndpoint,
    problem: String,
  ) -> Result<(), ConfigurationException> {
    if let Err(payload) = ActorError::catch(|| endpoint.started()) {
      endpoint.abandon_holding();
      Self::abandon_initial_routees(head, endpoint);
      return Err(Self::refuse_queue(problem, payload));
    }
    Ok(())
  }

  /// Starts the first routees of `pool` and runs its initial resize, while
  /// its endpoint holds what is sent to the pool.
  fn start_held_pool_routees(&self, head: &ActorRef, pool: PoolRoutees) -> Result<(), ConfigurationException> {
    let mut initial_routees = Vec::with_capacity(pool.routees.len());
    let mut pending = pool.routees.into_iter();
    while let Some(PreparedRoutee { path, props, mailbox }) = pending.next() {
      let routee_ref = ActorRef::for_mailbox(self.spawn_actor_id(&path), path.clone(), Arc::clone(&mailbox.1));
      let installed = match self.reserve_child(head, path) {
        | Ok(name) => {
          let routee = NewActor::new(name, routee_ref, ActorRefKind::Child, props, mailbox);
          let strategy = SupervisorStrategy::default_strategy();
          RouterPartFailure::of(|| {
            self.install_actor(routee, Some(head.clone()), strategy, SpawnOrigin::Inherited, false)
          })
        },
        | Err(error) => {
          drop(mailbox.1.close());
          Err(RouterPartFailure::Refused(error))
        },
      };
      let routee_ref = match installed {
        | Ok(routee_ref) => routee_ref,
        | Err(RouterPartFailure::Thrown(payload)) => {
          for routee in pending {
            routee.abandon();
          }
          pool.endpoint.set_routees(initial_routees);
          Self::abandon_initial_routees(head, &pool.endpoint);
          return Err(Self::refuse_queue(pool.problem, payload));
        },
        | Err(RouterPartFailure::Refused(_)) => {
          for routee in pending {
            routee.abandon();
          }
          pool.endpoint.set_routees(initial_routees);
          return Ok(());
        },
      };
      Self::queue_head_watch(head, SystemMessage::Watch { watchee: routee_ref.clone(), watcher: head.clone() });
      initial_routees.push(Routee::ActorRef(routee_ref));
    }
    pool.endpoint.set_routees(initial_routees);
    self.initial_resize(head, &pool.endpoint, &pool.routee_props, pool.problem)
  }

  /// Runs the initial resize of a pool with a resizer, after its first
  /// routees and before it starts.
  ///
  /// Mirrors `ResizablePoolCell.preSuperStart`, which calls
  /// `resize(initial = true)` from `RoutedActorCell.start` once the
  /// `nrOfInstances` routees are added. The resizer runs outside every lock.
  fn initial_resize(
    &self,
    head: &ActorRef,
    endpoint: &RoutedEndpoint,
    routee_props: &Props,
    problem: String,
  ) -> Result<(), ConfigurationException> {
    let Some(pool) = endpoint.resizable() else {
      return Ok(());
    };
    if !pool.take_initial_resize() {
      return Ok(());
    }
    // The original's `start` runs `preSuperStart` inside the `try` of
    // `ActorRefProvider.scala:745-762`, so a resizer that fails in
    // `isTimeForResize(0)` or `resize`, or a routee it asks for that is
    // refused, refuses the router.
    let due = match ActorError::catch(|| pool.resizer().is_time_for_resize(0)) {
      | Ok(due) => due,
      | Err(payload) => {
        Self::abandon_initial_routees(head, endpoint);
        return Err(Self::refuse_queue(problem, payload));
      },
    };
    if !due {
      return Ok(());
    }
    let current = endpoint.routees();
    let prior_record = pool.snapshot_exploring_record();
    let requested = match ActorError::catch(|| {
      pool.try_report_message_count(&current)?;
      pool.resizer().resize(&current)
    }) {
      | Ok(requested) => requested,
      | Err(payload) => {
        if let Some(record) = prior_record {
          pool.restore_exploring_record(record);
        }
        Self::abandon_initial_routees(head, endpoint);
        return Err(Self::refuse_queue(problem, payload));
      },
    };
    if requested > 0 {
      for _ in 0..requested {
        match RouterPartFailure::of(|| self.try_spawn_pool_routee(head, routee_props.clone())) {
          | Ok(routee) => {
            Self::queue_head_watch(head, SystemMessage::Watch { watchee: routee.clone(), watcher: head.clone() });
            endpoint.add_routee(Routee::ActorRef(routee));
          },
          | Err(failure) => {
            if let Some(record) = prior_record {
              pool.restore_exploring_record(record);
            }
            Self::abandon_initial_routees(head, endpoint);
            return Err(match failure {
              | RouterPartFailure::Thrown(payload) => Self::refuse_queue(problem, payload),
              | RouterPartFailure::Refused(ActorCreationError::Configuration(error)) => error,
              | RouterPartFailure::Refused(other) => panic!("spawn cannot conflict on child name: {other:?}"),
            });
          },
        }
      }
    } else if requested < 0 {
      let abandon = RoutedEndpoint::abandoned(&current, requested);
      endpoint.remove_routees(abandon);
      for routee in abandon {
        if let Routee::ActorRef(actor_ref) = routee {
          Self::queue_head_watch(head, SystemMessage::Unwatch { watchee: actor_ref.clone(), watcher: head.clone() });
          actor_ref.tell(PoisonPill, head.clone());
        }
      }
    }
    Ok(())
  }

  /// Queues the `Watch` or `Unwatch` of a routee at `head` without asking for a
  /// run. None is needed, also when `head` is idle until then:
  ///
  /// - before the start of `head`, its first run takes the message;
  /// - a retried start (`start_planned_pool`) is a part of the run of `head`, which
  ///   takes system messages until none is left, and looks again before it goes idle;
  /// - when the start of `head` is being refused, the close of its mailbox takes the
  ///   message out.
  ///
  /// `RoutedActorCell.start` watches its routees itself, before `super.start()`
  /// uses the dispatcher of the head for the first time
  /// (`RoutedActorCell.scala:114-130`). A run asked for here would take the failure
  /// of that first use, and the start of the head would not see it (#3010).
  fn queue_head_watch(head: &ActorRef, message: SystemMessage) {
    let Some(mailbox) = head.mailbox_endpoint() else {
      return;
    };
    if let Err(refused) = mailbox.system_enqueue(message) {
      mailbox.route_refused_system(refused, head.clone());
    }
  }

  /// Stops the routees a pool whose start is refused has made.
  fn abandon_initial_routees(head: &ActorRef, endpoint: &RoutedEndpoint) {
    let started = endpoint.routees();
    endpoint.set_routees(Vec::new());
    for routee in started {
      if let Routee::ActorRef(actor_ref) = routee {
        Self::queue_head_watch(head, SystemMessage::Unwatch { watchee: actor_ref.clone(), watcher: head.clone() });
        actor_ref.tell(PoisonPill, head.clone());
      }
    }
  }

  /// Prepares and starts the first routees of an attached pool and flushes
  /// held messages (used on restart retry when the head is already running).
  pub(super) fn start_planned_pool(&self, head: &ActorRef, plan: PoolPlan) -> Result<(), ConfigurationException> {
    let (endpoint, problem) = self.start_planned_pool_holding(head, plan)?;
    Self::finish_pool_routees_start(head, &endpoint, problem)
  }

  /// Prepares and starts the first routees of an attached pool in its
  /// guardian's turn while keeping `endpoint` holding until the head is
  /// scheduled (`RepointableActorRef.scala:129-131, 224-250`, #2652).
  pub(super) fn start_planned_pool_holding(
    &self,
    head: &ActorRef,
    plan: PoolPlan,
  ) -> Result<(Arc<RoutedEndpoint>, String), ConfigurationException> {
    let PoolPlan { endpoint, props, head_dispatcher, routee_props, count } = plan;
    let routees = self.prepare_pool_routees(&head.path(), &props, &head_dispatcher, &routee_props, count)?;
    let problem = Self::router_queue_problem(&head.path(), &props);
    self.start_pool_routees_holding(
      head,
      PoolRoutees { endpoint, routees, routee_props: Box::new(routee_props), problem },
    )
  }
}
