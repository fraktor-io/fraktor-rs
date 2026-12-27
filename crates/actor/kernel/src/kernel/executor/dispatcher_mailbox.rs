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

//! Dispatcher resolution, pool setup, configuration verification, and mailbox
//! construction for [`SharedTables`].

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_kernel_domain::dispatch::{
  DefaultDispatcherPolicy, DispatcherRef, DispatcherSelection, ExecutionContextTarget,
};
use fraktor_actor_port::{
  execution_host, executor::ExecutorSettings, sync::LockFactory, DispatcherExecutorFactory, PanicPayload,
};

use super::{
  actor_cell::ActorCell,
  cell::CellSetup,
  dispatcher_execution_context::DispatcherExecutionContext,
  executor_value::{Executor, ExecutorState, SharedTables, DEFAULT_THROUGHPUT, MANUAL_THROUGHPUT},
};
use crate::kernel::dispatch::calling_thread::{CallingThreadQueue, ManualExecutor};
use crate::kernel::message::Message;
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::next_actor_uid,
    deploy::{classify_dispatcher_ref, Deploy},
    dispatch_settings::{
      CapacityLimit, MailboxKind, MailboxSemantics, PushTimeout, DEFAULT_BOUNDED_MAILBOX_CAPACITY, DEFAULT_MAILBOX_ID,
    },
    error::ConfigurationError,
    supervision::ErrorCause,
    Props,
  },
  dispatch::{
    balancing_dispatcher::BalancingTeam,
    mailbox::{own_queue::OwnQueue, Mailbox},
    message_queue::{
      BlockingBoundedQueue, BoundedControlAwareQueue, BoundedQueue, ControlAwareQueue, LoggerQueue, MessageQueue,
      UnboundedQueue, UnstartedQueue,
    },
    pool::{
      DispatcherPool, ExecutionContextExecutor, HandOverFailure, LazyDispatcherExecutor, LazyDispatcherPrerequisites,
    },
    DispatcherKind, Dispatchers, MessageDispatcher, MessageDispatcherInterceptor, RunLimits, Throughput,
    ThroughputDeadline, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  message::Envelope,
  sync::{arc_dyn, Arc, LockCell},
};

#[cfg(feature = "test-support")]
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::setup::BootstrapSetup;
use crate::kernel::dispatch::message_queue::SingleConsumerQueue;
use crate::kernel::execution_context::Detour;
use crate::kernel::execution_host::catch_unwind;
use alloc::format;
use core::any::TypeId;
use core::mem;

#[cfg(test)]
#[path = "dispatcher_mailbox_test.rs"]
mod tests;

mod dispatcher_instance;
mod fallback_settings;
mod pinned_dispatcher_configurator;
mod plan;
mod slot_entrance;

pub(crate) use dispatcher_instance::DispatcherInstance;
use fallback_settings::fallback_settings;
pub(super) use fallback_settings::resolve_throughput_deadline;
pub(super) use pinned_dispatcher_configurator::PinnedDispatcherConfigurator;
use slot_entrance::SlotEntrance;

pub(super) use plan::{ConfiguredDispatcher, DispatcherLookup, MailboxPlan};

/// A mailbox, and what it tells the cell of its actor.
pub(super) type BuiltMailbox = (CellSetup, Arc<Mailbox<ActorCell>>);

/// The default executor factory, throughput, and optional pinned-capable
/// factory inherited by configured dispatchers that do not register an
/// executor of their own (#1753, #1754). The third element is `None` when the
/// default executor is a `BootstrapSetup` `ExecutionContextExecutor`, which
/// cannot guarantee a dedicated single thread per pinned actor.
pub(super) type DefaultExecutorFallback =
  (Arc<dyn DispatcherExecutorFactory>, Throughput, Option<Arc<dyn DispatcherExecutorFactory>>);

/// The pool of a system's dispatchers, the slot and throughput of each
/// dispatcher with an executor of its own, how to make the executor of each
/// actor of a pinned dispatcher, and the default executor fallback for
/// config-only dispatchers (#256, #1753, #1754).
type MadePool = (
  DispatcherPool,
  BTreeMap<String, DispatcherInstance>,
  BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>,
  Option<DefaultExecutorFallback>,
);

/// Where a mailbox runs among its system's pools: the slot of its executor,
/// the throughput of its runs, and whether the executor is its own.
pub(super) type PoolPlace = (usize, Throughput, bool);

impl SharedTables {
  /// Installs the dispatcher registry from `setup`.
  ///
  /// # Panics
  ///
  /// Panics when an alias of the default dispatcher leads to the empty name,
  /// which names no dispatcher: Pekko's `defaultGlobalDispatcher` throws
  /// `ConfigurationException` when the system starts.
  pub(super) fn apply_dispatch_setup(&self, setup: &ActorSystemSetup, waits: bool) {
    let numbers = self.platform().thread_factory().numbers();
    self.dispatcher_execution_context.install_thread_numbers(numbers.clone());
    let mut dispatchers =
      setup.get::<Dispatchers>().cloned().unwrap_or_default().map_factories(|factory| numbers.for_threads_of(factory));
    let default = self.default_dispatcher_under(&dispatchers);
    assert!(!default.is_empty(), "the default dispatcher [{DEFAULT_DISPATCHER_ID}] leads to the empty dispatcher name");
    let has_pinned =
      dispatchers.executor_registrations().iter().any(|registration| registration.pinned && registration.id == default);
    let has_shared = dispatchers
      .executor_registrations()
      .iter()
      .any(|registration| !registration.pinned && registration.id == default);
    // The dispatcher an alias of the default one leads to keeps an executor
    // of its own, as Pekko gives the default execution context only to a
    // dispatcher whose executor is the `default-executor`
    // (`DefaultExecutorServiceConfigurator`). A pinned default dispatcher
    // likewise keeps its dedicated pinned factory rather than taking the
    // bootstrap execution context (#1566).
    let allow_bootstrap =
      DefaultDispatcherPolicy::allows_bootstrap_override(default == DEFAULT_DISPATCHER_ID, has_shared, has_pinned);
    let context = setup
      .get::<BootstrapSetup>()
      .and_then(|bootstrap| bootstrap.default_execution_context())
      .filter(|_| allow_bootstrap);
    let prior_default_factory = dispatchers
      .executor_registrations()
      .iter()
      .find(|registration| !registration.pinned && registration.id == default)
      .map(|registration| Arc::clone(&registration.factory));
    let prior_default_interceptor = dispatchers
      .executor_registrations()
      .iter()
      .find(|registration| !registration.pinned && registration.id == default)
      .and_then(|registration| registration.interceptor.clone());
    let mut bootstrap_executor = None;
    if let Some(context) = context {
      let executor = Arc::new(ExecutionContextExecutor::new(Arc::clone(context), &*self.locks));
      bootstrap_executor = Some(Arc::clone(&executor));
      let factory: Box<dyn DispatcherExecutorFactory> = Box::new((*executor).clone());
      dispatchers = dispatchers.with_executor(&default, Arc::from(factory), Throughput::new(DEFAULT_THROUGHPUT));
      if let Some(interceptor) = prior_default_interceptor {
        dispatchers = dispatchers.with_interceptor(&default, interceptor);
      }
    }
    let given = bootstrap_executor.is_some();
    self.install_dispatchers(dispatchers, given, prior_default_factory, waits);
    if let Some(executor) = bootstrap_executor {
      if let Some(pool) = self.manual.pool() {
        pool.set_default_execution_context(executor);
      }
    }
    self.install_detour(given);
  }

  /// Gives the dispatchers their [`Detour`]: to the threads of the internal dispatcher,
  /// which Pekko also looks up once as the system starts (`Dispatchers.scala:136`), or to
  /// those of the default one. An execution context that was `given` to the system may
  /// stand behind either.
  fn install_detour(&self, given: bool) {
    let internal = self.dispatcher_context_of(INTERNAL_DISPATCHER_ID).ok().flatten();
    let threads = internal
      .and_then(|context| context.threads())
      .or_else(|| self.dispatcher_execution_context.threads())
      .map(boxed_executor);
    let detour = Detour::new(threads, given, Arc::downgrade(&self.internal_task_executor));
    self.dispatcher_execution_context.install_detour(detour);
  }

  /// Returns the dispatcher an actor that names none runs on when the system
  /// has `dispatchers`: the default id, or the dispatcher an alias of it in
  /// the system's `DispatchSettings` leads to, as
  /// [`resolve_dispatcher_id_in`](Self::resolve_dispatcher_id_in) resolves
  /// it once `dispatchers` is installed. An alias that leads nowhere leaves
  /// the requested id, which creation then refuses.
  fn resolved_dispatcher_under(&self, id: &str, dispatchers: &Dispatchers) -> String {
    self.inner.with(|s| {
      match s.dispatch_settings.resolve_dispatcher_with_fallback(id, |target| {
        dispatchers.has_dispatcher(target) || self.deployer.has_pool_dispatcher(target)
      }) {
        | Ok(Some((resolved, _))) => resolved.to_string(),
        | Ok(None) | Err(_) => id.to_string(),
      }
    })
  }

  fn default_dispatcher_under(&self, dispatchers: &Dispatchers) -> String {
    self.resolved_dispatcher_under(DEFAULT_DISPATCHER_ID, dispatchers)
  }

  fn internal_dispatcher_under(&self, dispatchers: &Dispatchers) -> String {
    self.resolved_dispatcher_under(INTERNAL_DISPATCHER_ID, dispatchers)
  }

  /// Resolves `..` (`DispatcherSameAsParent`) for a user-provided `/user`
  /// guardian, matching `ActorRefProvider.scala:574`.
  pub(super) fn resolve_guardian_props(props: Props) -> Props {
    match DispatcherSelection::resolve_for_user_guardian(classify_dispatcher_ref(props.dispatcher())) {
      | DispatcherSelection::UseDefault => props.with_dispatcher(DEFAULT_DISPATCHER_ID),
      | _ => props,
    }
  }

  /// Applies the deployment for `path` (when present) and resolves `..`
  /// (`DispatcherSameAsParent`) against an explicit `parent_dispatcher` when
  /// the parent cell is not yet registered (such as pool routees prepared
  /// before their router head is installed).
  pub(super) fn resolve_deployed_props_with_parent_dispatcher(
    &self,
    props: Props,
    path: &ActorPath,
    parent_dispatcher: Option<&str>,
  ) -> Props {
    let deploy = self.deployer.deployment_for(path);
    Self::overridden_props(props, deploy, parent_dispatcher)
  }

  /// Applies `deploy` (when present) to `props` and resolves `..`
  /// (`DispatcherSameAsParent`) against `parent_dispatcher`, matching
  /// `ActorRefProvider.scala:686-709`.
  pub(super) fn overridden_props(props: Props, deploy: Option<Deploy>, parent_dispatcher: Option<&str>) -> Props {
    match deploy {
      | Some(deploy) => deploy.applied_props_with_parent(props, parent_dispatcher),
      | None => Self::apply_parent_inheritance(props, parent_dispatcher),
    }
  }

  /// Resolves `..` (`DispatcherSameAsParent`) in `props` against `parent`'s
  /// recorded dispatcher without looking up a deployment section.
  #[cfg(feature = "test-support")]
  pub(super) fn resolve_inherited_props(&self, props: Props, parent: Option<&ActorRef>) -> Props {
    let parent_dispatcher = parent.filter(|parent_ref| self.is_local(parent_ref)).and_then(|parent_ref| {
      parent_ref.actor_node().filter(|node| node.is_active()).and_then(|node| node.dispatcher_id())
    });
    Self::apply_parent_inheritance(props, parent_dispatcher)
  }

  fn apply_parent_inheritance(props: Props, parent_dispatcher: Option<&str>) -> Props {
    if Self::takes_parent_dispatcher(&props) {
      props.with_dispatcher(parent_dispatcher.unwrap_or(DEFAULT_DISPATCHER_ID))
    } else {
      props
    }
  }

  /// Returns whether an actor of `props` takes the dispatcher of its parent,
  /// which a router does not.
  pub(super) fn takes_parent_dispatcher(props: &Props) -> bool {
    let dispatcher = classify_dispatcher_ref(props.dispatcher());
    !props.has_router()
      && matches!(
        DispatcherSelection::resolve_for_actor(false, DispatcherRef::NotGiven, dispatcher),
        DispatcherSelection::FromParent
      )
  }

  /// Returns the dispatcher `id` names, following aliases, with the
  /// throughput of its mailboxes (`Dispatchers.lookup`).
  pub(crate) fn lookup_dispatcher(&self, id: &str) -> Result<MessageDispatcher, String> {
    self.inner.with(|s| match self.resolve_dispatcher_id_in(s, id) {
      | DispatcherLookup::Configured(ConfiguredDispatcher { id: terminal, .. }) => {
        let kind = s.dispatchers.kind_of(terminal);
        let throughput = s
          .place_of(terminal)
          .map(|(_, throughput)| throughput)
          .or_else(|| {
            (s.pinned_factories.contains_key(terminal)
              || (s.default_executor_factory.as_ref().is_some_and(|(_, _, pinned)| pinned.is_some())
                && kind == Some(DispatcherKind::Pinned)))
            .then(|| Throughput::new(u32::MAX))
          })
          .unwrap_or_else(|| fallback_settings(self, s, terminal, kind).0);
        Ok(MessageDispatcher::new(terminal.to_string(), throughput))
      },
      | DispatcherLookup::Undefined => Err(format!("Dispatcher [{id}] not configured")),
      | DispatcherLookup::Broken(error) => Err(error.to_string()),
    })
  }

  /// Returns the execution context of the dispatcher `id` names, following
  /// aliases (`AbstractDispatcher.scala:142, 208-218`). A pinned
  /// dispatcher creates a fresh dedicated single-thread lazy executor per
  /// lookup (`Dispatchers.scala:395-404`, #154).
  pub(crate) fn execution_context_of(&self, id: &str) -> Result<Arc<dyn TaskExecutor>, String> {
    let context = self.dispatcher_context_of(id)?;
    Ok(context.map_or_else(|| self.execution_context(), boxed_executor))
  }

  /// Returns the execution context of the dispatcher `id` names, or `None` for the
  /// default one.
  fn dispatcher_context_of(&self, id: &str) -> Result<Option<DispatcherExecutionContext>, String> {
    let terminal = self.lookup_dispatcher(id)?.id().to_string();
    let is_default = terminal == self.lookup_dispatcher(DEFAULT_DISPATCHER_ID)?.id();
    let (kind, existing_slot, pinned, default_fallback, fallback_throughput, settings) = self.inner.with(|s| {
      let kind = s.dispatchers.kind_of(terminal.as_str());
      let existing_slot = s.place_of(terminal.as_str()).map(|(slot, _)| slot);
      let pinned = self.pinned_configurator_in(s, terminal.as_str(), existing_slot.is_some(), kind);
      let (ft, settings) = fallback_settings(self, s, terminal.as_str(), kind);
      let default_fallback = s.default_executor_factory.as_ref().map(|(factory, _, _)| (Arc::clone(factory), ft));
      (kind, existing_slot, pinned, default_fallback, ft, settings)
    });
    let builtin_factory = self.builtin_factory_for(terminal.as_str());
    let pool = self.manual.pool();
    let target = DefaultDispatcherPolicy::execution_context_target(
      kind.map(DispatcherKind::to_tag),
      is_default,
      existing_slot.is_some(),
      builtin_factory.is_some(),
      default_fallback.is_some(),
      pool.is_some(),
    );
    match target {
      | ExecutionContextTarget::CallingThread => Ok(Some(self.dispatcher_execution_context.on_calling_thread())),
      | ExecutionContextTarget::DefaultContext => Ok(None),
      | ExecutionContextTarget::ExistingSlot => {
        Ok(Some(self.shared_context(existing_slot.expect("ExistingSlot implies a slot"))))
      },
      | ExecutionContextTarget::BuiltinFallbackSlot | ExecutionContextTarget::DefaultFallbackSlot => {
        let (factory, throughput) = if target == ExecutionContextTarget::BuiltinFallbackSlot {
          (builtin_factory.expect("BuiltinFallbackSlot implies a built-in factory"), fallback_throughput)
        } else {
          default_fallback.expect("DefaultFallbackSlot implies a default factory")
        };
        let slot =
          self.ensure_fallback_pool(pool.expect("fallback implies a pool"), terminal, factory, throughput, settings).0;
        Ok(Some(self.shared_context(slot)))
      },
      | ExecutionContextTarget::PinnedDedicated => {
        let Some(pinned) = pinned else {
          return Err(format!("Dispatcher [{id}] has no executor to run tasks on"));
        };
        Ok(Some(self.dispatcher_execution_context.on_pinned(self.make_pinned(pinned))))
      },
      | ExecutionContextTarget::NoExecutor => Err(format!("Dispatcher [{id}] has no executor to run tasks on")),
    }
  }

  /// Returns the execution context of the shared dispatcher in `slot`, which
  /// keeps its slot as long as the system lives.
  fn shared_context(&self, slot: usize) -> DispatcherExecutionContext {
    let dispatcher = self.manual.pool().and_then(|pool| pool.dispatcher(slot));
    self.dispatcher_execution_context.on_dispatcher(dispatcher.expect("a shared dispatcher keeps its slot"))
  }

  /// Returns the boundary's dedicated executor factory for a built-in
  /// non-default dispatcher (`INTERNAL_DISPATCHER_ID` or
  /// `DEFAULT_BLOCKING_IO_DISPATCHER_ID`), if any. Its threads take their numbers
  /// from the counter of the system.
  fn builtin_factory_for(&self, terminal: &str) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    let factory = match classify_dispatcher_ref(Some(terminal)) {
      | DispatcherRef::Internal => self.boundary.internal_dispatcher_executor_factory(),
      | DispatcherRef::BlockingIo => self.boundary.blocking_io_dispatcher_executor_factory(),
      | _ => None,
    };
    factory.map(|factory| self.platform().thread_factory().numbers().for_threads_of(factory))
  }

  /// Returns the factory with which the boundary runs the actors of the default
  /// dispatcher, if it does.
  fn boundary_default_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    let factory =
      self.boundary.default_dispatcher_executor_factory().filter(|_| self.boundary.runs_default_dispatcher());
    factory.map(|factory| self.platform().thread_factory().numbers().for_threads_of(factory))
  }

  /// Installs the dispatcher registry that creation verifies against.
  fn install_dispatchers(
    &self,
    dispatchers: Dispatchers,
    bootstrap_context: bool,
    prior_default_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
    waits: bool,
  ) {
    let pool = self.make_pool(&dispatchers, bootstrap_context, prior_default_factory, waits);
    let default_id = self.default_dispatcher_under(&dispatchers);
    self.dispatcher_execution_context.set_shutdown_timeout(dispatchers.shutdown_timeout_of(&default_id));
    let previous = self.inner.with(|s| mem::replace(&mut s.dispatchers, dispatchers));
    drop(previous);
    if let Some((pool, instances, pinned, default_fallback)) = pool {
      let previous = self.inner.with(|s| {
        (
          mem::replace(&mut s.dispatcher_instances, instances),
          mem::replace(&mut s.pinned_factories, pinned),
          mem::replace(&mut s.default_executor_factory, default_fallback),
        )
      });
      drop(previous);
      if let Some(dispatcher) = pool.default_slot().and_then(|slot| pool.dispatcher(slot)) {
        self.dispatcher_execution_context.install_default(dispatcher);
      }
      let entrance = arc_dyn(SlotEntrance::new(self.self_handle.clone()), |entrance| entrance);
      self.manual.install_pool(pool, entrance);
    }
  }

  /// What the system gives a thread pool dispatcher.
  fn lazy_dispatcher_prerequisites(&self) -> LazyDispatcherPrerequisites<'_> {
    LazyDispatcherPrerequisites { scheduler: self.active_scheduler_weak(), locks: &*self.locks }
  }

  /// Makes the pool that hands registered dispatchers the system's tasks
  /// (#256). Each dispatcher names its threads `<system name>-<dispatcher id>`
  /// as Pekko's `MonitorableThreadFactory` does.
  ///
  /// # Panics
  ///
  /// Panics when the system's setup does not hold `DispatcherPrerequisites`:
  /// a pool thread that runs a mailbox must be able to wait for the permit.
  fn make_pool(
    &self,
    dispatchers: &Dispatchers,
    bootstrap_context: bool,
    prior_default_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
    waits: bool,
  ) -> Option<MadePool> {
    let registrations = dispatchers.executor_registrations();
    let has_builtin_boundary_factory = waits
      && (self.boundary.internal_dispatcher_executor_factory().is_some()
        || self.boundary.blocking_io_dispatcher_executor_factory().is_some()
        || self.boundary_default_factory().is_some());
    if registrations.is_empty() && !has_builtin_boundary_factory {
      return None;
    }
    let gate = self.self_handle.clone();
    assert!(waits, "a system whose dispatchers have executors needs DispatcherPrerequisites in its setup");
    let system = self.root.root().address().system().to_string();
    let lazy = |id: &str,
                factory: &Arc<dyn DispatcherExecutorFactory>,
                settings: Option<ExecutorSettings>,
                interceptor: Option<Arc<dyn MessageDispatcherInterceptor>>| {
      let (name, timeout, prerequisites) =
        (format!("{system}-{id}"), dispatchers.shutdown_timeout_of(id), self.lazy_dispatcher_prerequisites());
      if settings.is_some() {
        LazyDispatcherExecutor::with_settings(name, Arc::clone(factory), settings, timeout, prerequisites, interceptor)
      } else {
        LazyDispatcherExecutor::intercepted(name, Arc::clone(factory), timeout, prerequisites, interceptor)
      }
    };
    let mut executors: Vec<Arc<LazyDispatcherExecutor>> = Vec::new();
    let mut instances = BTreeMap::new();
    let pinned: BTreeMap<String, Arc<dyn DispatcherExecutorFactory>> = registrations
      .iter()
      .filter(|registration| registration.pinned)
      .map(|registration| (registration.id.clone(), Arc::clone(&registration.factory)))
      .collect();
    for registration in registrations.iter().filter(|registration| !registration.pinned) {
      instances.insert(registration.id.clone(), DispatcherInstance::placed(executors.len(), registration.throughput));
      executors.push(lazy(&registration.id, &registration.factory, None, registration.interceptor.clone()));
    }
    // The work of no mailbox, such as the user guardian's turns, runs where
    // an actor that names no dispatcher runs (#1630). CoordinatedShutdown and
    // internal wake tasks run on `internal-dispatcher` so blocking user actors
    // on the default dispatcher cannot starve shutdown (`reference.conf:638-651`,
    // `CoordinatedShutdown.scala:715-717`). When a resolved dispatcher has no
    // explicit registration of its own, materialize its boundary executor (for
    // built-in dispatchers) or, for the default dispatcher, inherit the
    // registered `DEFAULT_DISPATCHER_ID` factory so guardian and actor tasks
    // keep running automatically instead of falling back to the manual queue.
    // A boundary that runs the default dispatcher supplies its executor when
    // the setup registers none (#2298).
    // A system whose default dispatcher has no executor is driven by its
    // caller, and so are its shutdown tasks (#1229), unless its setup registers
    // threads for the internal dispatcher.
    let default_id = self.default_dispatcher_under(dispatchers);
    let internal_id = self.internal_dispatcher_under(dispatchers);
    let inherits_default = Self::inherits_default_executor(dispatchers.kind_of(default_id.as_str()));
    let default_fallback = registrations
      .iter()
      .find(|registration| !registration.pinned && registration.id == default_id)
      .or_else(|| {
        inherits_default
          .then(|| {
            registrations.iter().find(|registration| !registration.pinned && registration.id == DEFAULT_DISPATCHER_ID)
          })
          .flatten()
      })
      .map(|registration| {
        let pinned_factory =
          if bootstrap_context { prior_default_factory.clone() } else { Some(Arc::clone(&registration.factory)) };
        (Arc::clone(&registration.factory), registration.throughput, pinned_factory)
      })
      .or_else(|| {
        let factory = self.boundary_default_factory().filter(|_| inherits_default)?;
        Some((Arc::clone(&factory), Throughput::new(DEFAULT_THROUGHPUT), Some(factory)))
      });
    for builtin_id in [default_id.as_str(), internal_id.as_str()] {
      let default_has_executor =
        instances.contains_key(default_id.as_str()) || pinned.contains_key(default_id.as_str());
      if !instances.contains_key(builtin_id)
        && !pinned.contains_key(builtin_id)
        && (builtin_id == default_id.as_str() || default_has_executor)
        && Self::inherits_default_executor(dispatchers.kind_of(builtin_id))
      {
        let fallback = (builtin_id == default_id.as_str()).then_some(default_fallback.as_ref()).flatten();
        if let Some(factory) =
          self.builtin_factory_for(builtin_id).or_else(|| fallback.map(|(factory, _, _)| Arc::clone(factory)))
        {
          let ds_settings = self.inner.with(|s| {
            [
              s.dispatch_settings.dispatcher_executor_settings(builtin_id),
              self.deployer.pool_dispatcher_settings(builtin_id),
            ]
            .into_iter()
            .flatten()
            .reduce(ExecutorSettings::with_fallback)
          });
          let (throughput, effective) = dispatchers.resolve_fallback_settings(
            builtin_id,
            builtin_id,
            Self::builtin_default_throughput(builtin_id),
            fallback.map(|(_, throughput, _)| throughput.messages()),
            MANUAL_THROUGHPUT,
            |_| ds_settings,
          );
          instances.insert(builtin_id.to_string(), DispatcherInstance::placed(executors.len(), throughput));
          executors.push(lazy(builtin_id, &factory, effective, None));
        }
      }
    }
    let default_slot = instances.get(default_id.as_str()).and_then(|instance| instance.place).map(|(slot, _)| slot);
    let internal_slot = instances.get(internal_id.as_str()).and_then(|instance| instance.place).map(|(slot, _)| slot);
    let make_pinned = |id: &str, factory: &Arc<dyn DispatcherExecutorFactory>| {
      let settings = self.inner.with(|s| {
        dispatchers.resolve_executor_settings(id, &default_id, |id| fallback_settings::configured_settings(self, s, id))
      });
      let thread_pool = factory.makes_thread_pool(&settings).then_some(settings);
      let (name, timeout) = (format!("{system}-{id}"), dispatchers.shutdown_timeout_of(id));
      let prerequisites = self.lazy_dispatcher_prerequisites();
      LazyDispatcherExecutor::pinned(name, Arc::clone(factory), thread_pool, timeout, prerequisites)
    };
    let pinned_default = pinned.get(default_id.as_str()).map(|factory| make_pinned(&default_id, factory));
    let pinned_internal = if internal_slot.is_none() && internal_id != default_id {
      pinned.get(internal_id.as_str()).map(|factory| make_pinned(&internal_id, factory))
    } else {
      None
    };
    let rejected = Box::new(move |failure: Option<HandOverFailure>| {
      if let Some(gate) = gate.upgrade() {
        Executor::lend(&gate, |executor| match failure {
          | Some(HandOverFailure::RejectedTwice(refusal)) => executor.publish_rejected_registration(refusal),
          | Some(HandOverFailure::Kept(refused)) => executor.publish_kept_registration(refused),
          | None => {},
        });
      }
    });
    let pool = DispatcherPool::with_dispatchers(executors, default_slot, pinned_default, rejected, &*self.locks)
      .with_internal_dispatcher(internal_slot, pinned_internal);
    Some((pool, instances, pinned, default_fallback))
  }

  /// Runs the first runnable task of the executor `slot` of the pools in the
  /// list, on a thread of that executor (#256).
  pub(super) fn run_ticket(&self, slot: usize) {
    if self.is_terminated() {
      return;
    }
    self.fire_due_timers();
    match ManualExecutor::pop_for(&self.manual, slot) {
      | Some(task) => self.run_ticket_task(task),
      | None => self.manual.park_ticket(slot),
    }
  }

  /// Returns whether `id` is configured either in `Dispatchers` or as a
  /// deployment `pool-dispatcher` section in `Deployer` (#1754).
  fn has_configured_dispatcher_in(&self, state: &ExecutorState, id: &str) -> bool {
    state.dispatchers.has_dispatcher(id) || self.deployer.has_pool_dispatcher(id)
  }

  /// Resolves `id` against `DispatchSettings` (allowing alias chains to
  /// terminate at a dispatcher registered in `Dispatchers` or a deployment
  /// `pool-dispatcher`) and then against `Dispatchers` / `Deployer` directly.
  fn resolve_dispatcher_id_in<'a>(&self, state: &'a ExecutorState, id: &'a str) -> DispatcherLookup<'a> {
    match state
      .dispatch_settings
      .resolve_dispatcher_with_fallback(id, |target| self.has_configured_dispatcher_in(state, target))
    {
      | Ok(Some((id, definition))) => {
        return DispatcherLookup::Configured(ConfiguredDispatcher { id, definition, named: true });
      },
      | Ok(None) => {},
      | Err(error) => return DispatcherLookup::Broken(error),
    }
    if self.has_configured_dispatcher_in(state, id) {
      DispatcherLookup::Configured(ConfiguredDispatcher { id, definition: None, named: true })
    } else {
      DispatcherLookup::Undefined
    }
  }

  pub(super) fn has_mailbox_in(state: &ExecutorState, id: Option<&str>) -> bool {
    let Some(id) = id.filter(|id| !id.is_empty()) else {
      return true;
    };
    id == DEFAULT_MAILBOX_ID || state.dispatch_settings.resolve_mailbox(id).is_ok_and(|definition| definition.is_some())
  }

  /// Resolves the dispatcher a recipe names.
  ///
  /// An explicit empty name first resolves the raw empty key of the
  /// system's `DispatchSettings`, so a definition or alias registered
  /// under the empty key takes precedence even when the default id is
  /// broken. Only when the empty key is undefined does the name fall
  /// back to the default id, which is the port's treatment of "no
  /// dispatcher". An omitted name uses the default id directly.
  ///
  /// The empty key cannot have a mailbox kind alone: setting the kind defines
  /// the key, and an alias removes both.
  pub(super) fn lookup_dispatcher_in<'a>(&self, state: &'a ExecutorState, id: Option<&'a str>) -> DispatcherLookup<'a> {
    let default = || match self.resolve_dispatcher_id_in(state, DEFAULT_DISPATCHER_ID) {
      | DispatcherLookup::Configured(dispatcher) => {
        DispatcherLookup::Configured(ConfiguredDispatcher { named: false, ..dispatcher })
      },
      | refused => refused,
    };
    match id {
      | None => default(),
      | Some(id) if id.is_empty() => {
        match state
          .dispatch_settings
          .resolve_dispatcher_with_fallback(id, |target| self.has_configured_dispatcher_in(state, target))
        {
          | Ok(Some((id, definition))) => {
            DispatcherLookup::Configured(ConfiguredDispatcher { id, definition, named: true })
          },
          | Err(error) => DispatcherLookup::Broken(error),
          | Ok(None) => default(),
        }
      },
      | Some(id) => self.resolve_dispatcher_id_in(state, id),
    }
  }

  /// Returns the kind of the dispatcher `id` names. An alias that leads to
  /// the calling-thread dispatcher is followed to it (#259); any other name
  /// keeps the kind of the name itself, as before, so that an alias to a
  /// dispatcher the settings define reads as the default one.
  #[cfg(feature = "test-support")]
  pub(super) fn dispatcher_kind_in(&self, state: &ExecutorState, id: Option<&str>) -> Option<DispatcherKind> {
    let resolved = match self.lookup_dispatcher_in(state, id) {
      | DispatcherLookup::Configured(dispatcher) => state.dispatchers.kind_of(dispatcher.id),
      | _ => None,
    };
    match resolved {
      | Some(DispatcherKind::CallingThread | DispatcherKind::Pinned) => resolved,
      | _ => state.dispatchers.kind_of(Self::effective_dispatcher(id)),
    }
  }

  /// Returns the dispatcher id a name selects, treating the empty
  /// string as the default id Pekko uses for an unspecified name.
  pub(super) fn effective_dispatcher(id: Option<&str>) -> &str {
    match id {
      | Some(id) if !id.is_empty() => id,
      | _ => DEFAULT_DISPATCHER_ID,
    }
  }

  /// Returns the mailbox id a name selects, treating the empty string
  /// as the default id Pekko uses for an unspecified name.
  pub(super) fn effective_mailbox(id: Option<&str>) -> &str {
    match id {
      | Some(id) if !id.is_empty() => id,
      | _ => DEFAULT_MAILBOX_ID,
    }
  }

  /// Builds the outer `ConfigurationError` matching
  /// `ActorRefProvider.scala:723-725` with `inner` attached as its source.
  pub(super) fn configuration_problem(
    path: &ActorPath,
    dispatcher: &str,
    mailbox: &str,
    inner: String,
  ) -> ConfigurationError {
    ConfigurationError::with_source(
      format!("configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]"),
      ConfigurationError::new(inner),
    )
  }

  /// Builds the message of `ActorRefProvider.scala:723-725` for a queue
  /// factory that threw while creating the actor at `path`.
  pub(super) fn queue_problem(path: &ActorPath, props: &Props) -> String {
    let dispatcher = Self::effective_dispatcher(props.dispatcher());
    let mailbox = Self::effective_mailbox(props.mailbox());
    format!("configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]")
  }

  /// Answers a queue factory that threw while creating an actor: the
  /// creation is refused with a `ConfigurationError` that keeps the
  /// thrown value as its cause (`ActorRefProvider.scala:720-725`).
  pub(super) fn refuse_queue(problem: String, payload: PanicPayload) -> ConfigurationError {
    ConfigurationError::with_thrown(problem, ErrorCause::from_payload(payload))
  }

  /// Verifies the configuration of a creation at `path`, in Pekko's
  /// order: the dispatcher, then the mailbox, then a router left to be
  /// taken from a deployment that names none. Returns the mailbox of the
  /// actor at `path`: the plain actor, or the head of a router.
  pub(super) fn verify_configuration(
    &self,
    props: &Props,
    path: &ActorPath,
  ) -> Result<MailboxPlan, ConfigurationError> {
    if let Some(plan) = self.cached_default_plan(props) {
      return Ok(plan);
    }
    self.inner.with(|s| self.verify_configuration_in(s, props, path))
  }

  pub(super) fn verify_configuration_in(
    &self,
    s: &ExecutorState,
    props: &Props,
    path: &ActorPath,
  ) -> Result<MailboxPlan, ConfigurationError> {
    let head = props
      .router()
      .map(|router| router.router_dispatcher.as_deref())
      .or_else(|| props.group_router().map(|group| group.router_dispatcher.as_deref()))
      .or_else(|| props.router_from_config().map(|from_config| from_config.router_dispatcher.as_deref()))
      .or_else(|| props.custom_router().map(|_| None));
    if let Some(head) = head {
      return self.verify_router_configuration_in(s, head, props, path);
    }
    let dispatcher = props.dispatcher();
    let name = dispatcher.unwrap_or(DEFAULT_DISPATCHER_ID);
    let mailbox_name = Self::effective_mailbox(props.mailbox());
    let found = match self.lookup_dispatcher_in(s, dispatcher) {
      | DispatcherLookup::Undefined => {
        return Err(ConfigurationError::new(format!("Dispatcher [{name}] not configured for path {path}")));
      },
      | DispatcherLookup::Broken(error) => {
        return Err(Self::configuration_problem(path, name, mailbox_name, error.to_string()));
      },
      | found => found,
    };
    Self::verify_mailbox(s, props, path)?;
    self
      .plan_mailbox_in(s, &found, props.mailbox(), props.mailbox_requirement())
      .map_err(|error| Self::configuration_problem(path, Self::effective_dispatcher(dispatcher), mailbox_name, error))
  }

  /// Verifies a router creation at `path` in Pekko's order
  /// (`ActorRefProvider.scala:734-762`, `routing/RoutedActorRef.scala:48-53`):
  /// 1. `hasDispatcher` for routees, then router (unwrapped);
  /// 2. inside the router `try`: router dispatcher lookup, router mailbox,
  ///    routee dispatcher lookup, routee mailbox, `BalancingDispatcher` head
  ///    refusal, and `FromConfig` verification.
  fn verify_router_configuration_in(
    &self,
    s: &ExecutorState,
    head: Option<&str>,
    props: &Props,
    path: &ActorPath,
  ) -> Result<MailboxPlan, ConfigurationError> {
    let routee = props.dispatcher();
    let routee_name = Self::effective_dispatcher(routee);
    let routee_lookup = self.lookup_dispatcher_in(s, routee);
    if matches!(routee_lookup, DispatcherLookup::Undefined) {
      return Err(ConfigurationError::new(format!("Dispatcher [{routee_name}] not configured for routees of {path}")));
    }
    let head_lookup = self.lookup_dispatcher_in(s, Some(head.unwrap_or(DEFAULT_DISPATCHER_ID)));
    let mailbox_name = Self::effective_mailbox(props.mailbox());
    let wrap = |inner: String| {
      ConfigurationError::with_source(
        Self::router_problem(path, head, routee, mailbox_name),
        ConfigurationError::new(inner),
      )
    };
    let resolved_head = match &head_lookup {
      | DispatcherLookup::Configured(dispatcher) => dispatcher.id,
      | DispatcherLookup::Undefined => {
        return Err(ConfigurationError::new(format!("Dispatcher [{routee_name}] not configured for router of {path}")));
      },
      | DispatcherLookup::Broken(error) => return Err(wrap(error.to_string())),
    };
    if !Self::has_mailbox_in(s, props.mailbox()) {
      let mailbox = props.mailbox().unwrap_or_default();
      return Err(wrap(format!("Mailbox Type [{mailbox}] not configured")));
    }
    let head_plan = self.plan_mailbox_in(s, &head_lookup, props.mailbox(), None).map_err(wrap)?;
    if let DispatcherLookup::Broken(error) = &routee_lookup {
      return Err(wrap(error.to_string()));
    }
    self.plan_mailbox_in(s, &routee_lookup, props.mailbox(), props.mailbox_requirement()).map_err(wrap)?;
    if s.dispatchers.kind_of(resolved_head) == Some(DispatcherKind::Balancing) {
      let uid = next_actor_uid();
      return Err(wrap(format!(
        "Configuration for Actor[{path}#{uid}] is invalid - you can not use a 'BalancingDispatcher' as a Router's dispatcher, you can however use it for the routees."
      )));
    }
    if props.router_from_config().is_some() {
      return Err(Self::missing_router_configuration(path, head, routee, mailbox_name));
    }
    Ok(head_plan)
  }

  /// Refuses a creation at `path` from `props` that name an undefined mailbox.
  fn verify_mailbox(s: &ExecutorState, props: &Props, path: &ActorPath) -> Result<(), ConfigurationError> {
    if Self::has_mailbox_in(s, props.mailbox()) {
      return Ok(());
    }
    let mailbox = props.mailbox().unwrap_or_default();
    Err(Self::configuration_problem(
      path,
      Self::effective_dispatcher(props.dispatcher()),
      mailbox,
      format!("Mailbox Type [{mailbox}] not configured"),
    ))
  }

  /// Lazily creates and caches a shared executor for a configured dispatcher
  /// `id` that inherited the system's default executor factory (#1753, #1754, #88).
  fn ensure_fallback_pool(
    &self,
    pool: &DispatcherPool,
    id: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    throughput: Throughput,
    executor_settings: Option<ExecutorSettings>,
  ) -> PoolPlace {
    let system = self.root.root().address().system().to_string();
    let shutdown_timeout = self.inner.with(|s| s.dispatchers.shutdown_timeout_of(&id));
    let dispatcher = LazyDispatcherExecutor::with_settings(
      format!("{system}-{id}"),
      factory,
      executor_settings,
      shutdown_timeout,
      self.lazy_dispatcher_prerequisites(),
      None,
    );
    let slot = pool.add_dispatcher(dispatcher);
    let (chosen, duplicate) = self.inner.with(|s| {
      let place = &mut s.dispatcher_instances.entry(id).or_default().place;
      let taken = place.is_some();
      (*place.get_or_insert((slot, throughput)), taken)
    });
    if duplicate {
      pool.remove(slot);
    }
    (chosen.0, chosen.1, false)
  }

  /// Builds a mailbox of `kind`. The queue of an `attached` actor is built
  /// later, in its guardian's turn ([`UnstartedQueue`]). The mailbox runs on
  /// the executor `pool` names, with its throughput and the deadline of its
  /// runs, or by hand when it names none.
  pub(super) fn build_mailbox_for(
    &self,
    capacities: (CapacityLimit, CapacityLimit),
    kind: MailboxKind,
    deferred: bool,
    attached: bool,
    (pool, deadline): (Option<PoolPlace>, Option<ThroughputDeadline>),
    calling_thread: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let throughput = pool.map_or(Throughput::new(MANUAL_THROUGHPUT), |(_, throughput, _)| throughput);
    self.build_mailbox_with_timeout(
      (capacities, PushTimeout::DEFAULT),
      kind,
      deferred,
      attached,
      pool,
      self.run_limits(throughput, deadline),
      calling_thread,
      None,
    )
  }

  /// Returns the limits of one run. The deadline is measured on the clock of the
  /// system, and a platform without one has no deadline.
  fn run_limits(&self, throughput: Throughput, deadline: Option<ThroughputDeadline>) -> RunLimits {
    let limits = RunLimits::new(throughput);
    match deadline.and_then(|deadline| Some((deadline, self.scheduler.monotonic_clock()?))) {
      | Some((deadline, clock)) => limits.with_deadline(deadline, clock),
      | None => limits,
    }
  }

  #[allow(clippy::too_many_arguments)]
  fn build_mailbox_with_timeout(
    &self,
    (mut capacities, push_timeout): ((CapacityLimit, CapacityLimit), PushTimeout),
    kind: MailboxKind,
    deferred: bool,
    attached: bool,
    pool: Option<PoolPlace>,
    limits: RunLimits,
    calling_thread: bool,
    team: Option<Arc<BalancingTeam<ActorCell>>>,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let bounded_capacity = capacities.0.bound().unwrap_or(DEFAULT_BOUNDED_MAILBOX_CAPACITY);
    if kind.is_bounded_builtin() {
      capacities.0 = CapacityLimit::from_count(bounded_capacity);
    } else if !matches!(kind, MailboxKind::Custom(_, _)) {
      capacities.0 = CapacityLimit::Unlimited;
    }
    let is_logger_queue = matches!(kind, MailboxKind::Logger);
    let has_bounded_deque = matches!(
      kind,
      MailboxKind::Bounded | MailboxKind::BoundedDeque | MailboxKind::Custom(_, MailboxSemantics::BoundedDeque)
    );
    let has_plain_queue = kind.queues_plainly() && team.is_none() && !calling_thread;
    // The queue of an attached actor changes at its start, so it stays behind the trait.
    if has_plain_queue && !attached {
      let queue = OwnQueue::new(!matches!(kind, MailboxKind::SingleConsumerOnlyUnboundedMailbox));
      let route = Arc::clone(&self.refused_route);
      let mailbox = Mailbox::for_actor_with_own_queue(queue, limits, Arc::downgrade(&self.manual), route);
      let mailbox = self.finish_mailbox(Self::with_place(mailbox, pool), deferred, is_logger_queue, has_bounded_deque);
      mailbox.enter_table();
      return Ok((CellSetup { capacities, wrong_queue: None }, mailbox));
    }
    let control = Arc::clone(&self.control_messages);
    let locks = Arc::clone(&self.locks);
    let build: Arc<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync> =
      Arc::from(Box::new(move || Self::new_queue(&kind, bounded_capacity, push_timeout, &control, &*locks))
        as Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>);
    let queue_locks = Arc::clone(&self.locks);
    let boundary = Arc::clone(&self.boundary);
    let wrap_calling_thread = move |initial: Arc<dyn MessageQueue>,
                                    factory: Arc<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>|
          -> Arc<dyn MessageQueue> {
      let boundary = Arc::clone(&boundary);
      let context_key: Arc<dyn Fn() -> usize + Send + Sync> = Arc::from(Box::new(move || {
        execution_host()
          .context_id()
          .or_else(|| boundary.reentry_context_id())
          .filter(|context| *context != usize::MAX)
          .unwrap_or(0)
      })
        as Box<dyn Fn() -> usize + Send + Sync>);
      Arc::from(Box::new(CallingThreadQueue::with_initial(
        initial,
        Box::new(move || factory()),
        context_key,
        Box::new(|context| execution_host().is_context_live(context)),
        &*queue_locks,
      )) as Box<dyn MessageQueue>)
    };
    let (queue, unstarted) = if attached {
      let unstarted = Arc::new(match &team {
        | Some(team) => UnstartedQueue::shared(Arc::clone(team.queue()), &*self.locks),
        | None if calling_thread => {
          let build_inner = Arc::clone(&build);
          UnstartedQueue::new(
            Box::new(move || {
              let initial = build_inner();
              wrap_calling_thread(initial, Arc::clone(&build_inner))
            }),
            &*self.locks,
          )
        },
        | None => {
          let build_inner = Arc::clone(&build);
          UnstartedQueue::new(Box::new(move || build_inner()), &*self.locks)
        },
      });
      (Arc::from(Box::new(Arc::clone(&unstarted)) as Box<dyn MessageQueue>), Some(unstarted))
    } else if let Some(team) = &team {
      (Arc::clone(team.queue()), None)
    } else if calling_thread {
      let build_first = Arc::clone(&build);
      let initial = catch_unwind(move || build_first())?;
      (wrap_calling_thread(initial, build), None)
    } else {
      (catch_unwind(move || build())?, None)
    };
    let limits = if calling_thread { RunLimits::calling_thread() } else { limits };
    let mailbox = Mailbox::for_actor(queue, limits, Arc::downgrade(&self.manual), Arc::clone(&self.refused_route))
      .with_team(team)
      .with_plain_queue(has_plain_queue);
    let mailbox = match unstarted {
      | Some(unstarted) => mailbox.with_unstarted_queue(unstarted),
      | None => mailbox,
    };
    let mailbox = self.finish_mailbox(Self::with_place(mailbox, pool), deferred, is_logger_queue, has_bounded_deque);
    mailbox.enter_table();
    Ok((CellSetup { capacities, wrong_queue: None }, mailbox))
  }

  /// Puts a new mailbox on its dispatcher among the pools.
  fn with_place(mailbox: Mailbox<ActorCell>, pool: Option<PoolPlace>) -> Mailbox<ActorCell> {
    match pool {
      | Some((slot, _, true)) => mailbox.with_pinned_slot(slot),
      | place => mailbox.with_pool_slot(place.map(|(slot, _, _)| slot)),
    }
  }

  /// Builds the queue a mailbox of `kind` names. A queue factory of the
  /// user's may throw.
  fn new_queue(
    kind: &MailboxKind,
    bounded_capacity: usize,
    push_timeout: PushTimeout,
    control: &Arc<LockCell<BTreeSet<TypeId>>>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let control_pred = || {
      let table = Arc::clone(control);
      move |m: &Message| {
        // An envelope of the user's may use the system while it answers.
        let marker = m.marker_type_id();
        table.with(|t| t.contains(&marker))
      }
    };
    match kind {
      | MailboxKind::SingleConsumerOnlyUnboundedMailbox => {
        boxed_queue(SingleConsumerQueue::new(CapacityLimit::Unlimited, locks))
      },
      | MailboxKind::NonBlockingBoundedMailbox => {
        boxed_queue(SingleConsumerQueue::new(CapacityLimit::from_count(bounded_capacity), locks))
      },
      | MailboxKind::Unbounded | MailboxKind::UnboundedDeque => boxed_queue(UnboundedQueue::new(locks)),
      | MailboxKind::Bounded | MailboxKind::BoundedDeque => match push_timeout {
        | PushTimeout::Immediate => boxed_queue(BoundedQueue::new(bounded_capacity, locks)),
        | PushTimeout::Finite(_) | PushTimeout::Infinite => {
          boxed_queue(BlockingBoundedQueue::with_push_timeout(bounded_capacity, push_timeout, locks))
        },
      },
      | MailboxKind::UnboundedControlAware => boxed_queue(ControlAwareQueue::new(control_pred(), locks)),
      | MailboxKind::BoundedControlAware => {
        boxed_queue(BoundedControlAwareQueue::with_push_timeout(bounded_capacity, push_timeout, control_pred(), locks))
      },
      | MailboxKind::Logger => boxed_queue(LoggerQueue::new(locks)),
      | MailboxKind::Custom(factory, _) => factory.create_queue(locks),
    }
  }

  /// Gives a new mailbox the routes and the reservation tracker of this
  /// system.
  pub(super) fn finish_mailbox(
    &self,
    mailbox: Mailbox<ActorCell>,
    deferred: bool,
    is_logger_queue: bool,
    has_bounded_deque: bool,
  ) -> Arc<Mailbox<ActorCell>> {
    let mailbox = mailbox
      .with_deferred_start(deferred)
      .with_reservations(Arc::clone(&self.reservations))
      .with_refused_system_route(Arc::clone(&self.refused_system_route))
      .with_failure_catcher(self.catcher.clone())
      .with_logger_queue(is_logger_queue)
      .with_bounded_deque(has_bounded_deque);
    let mailbox = if is_logger_queue {
      let weak_shared = self.inner.with(|s| s.self_shared.clone());
      mailbox.with_late_drain_route(Arc::from(Box::new(move |envelopes: Vec<Envelope>| {
        if let Some(shared) = weak_shared.upgrade() {
          let log_level = shared.inner.with(|s| s.event_stream.clone()).and_then(|stream| stream.log_level());
          let sink = shared.event_sink();
          LoggerQueue::flush_envelopes(envelopes, log_level, sink.as_deref());
        }
      }) as Box<dyn Fn(Vec<Envelope>) + Send + Sync>))
    } else {
      mailbox
    };
    Arc::new(mailbox)
  }
}

fn boxed_queue<Q: MessageQueue + 'static>(queue: Q) -> Arc<dyn MessageQueue> {
  Arc::from(Box::new(queue) as Box<dyn MessageQueue>)
}

fn boxed_executor<E: TaskExecutor + 'static>(executor: E) -> Arc<dyn TaskExecutor> {
  Arc::from(Box::new(executor) as Box<dyn TaskExecutor>)
}
