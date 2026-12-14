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
  borrow::Cow,
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_kernel_domain::dispatch::{
  DefaultDispatcherPolicy, DispatcherLookupVerdict, DispatcherRef, DispatcherSelection, ExecutionContextTarget,
};
use fraktor_actor_port::{
  sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, ExecutorKind, ExecutorSettings, PanicPayload,
};

use super::{
  actor_cell::ActorCell,
  executor_value::{
    fallback_closed_system_message, Executor, ExecutorState, SharedTables, SpawnOrigin, ACTOR_LOG_CLASS,
    DEFAULT_THROUGHPUT, MANUAL_THROUGHPUT,
  },
};
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    deploy::classify_dispatcher_ref,
    dispatch_settings::{
      CapacityLimit, DispatchResolutionError, MailboxKind, MailboxRequirement, MailboxSemantics, PushTimeout,
      DEFAULT_BOUNDED_MAILBOX_CAPACITY, DEFAULT_MAILBOX_ID,
    },
    logging::Error,
    supervision::ErrorCause,
    ConfigurationException, Props,
  },
  dispatch::{
    BlockingBoundedQueue, BoundedControlAwareQueue, BoundedQueue, ControlAwareQueue, DispatcherKind, DispatcherPool,
    Dispatchers, ExecutionContextExecutor, LazyDispatcherExecutor, LoggerQueue, Mailbox, MessageDispatcher,
    MessageDispatcherInterceptor, MessageQueue, RunLimits, SystemMessage, Throughput, Ticket, UnboundedQueue,
    UnstartedQueue, DEFAULT_DISPATCHER_ID,
  },
  sync::{Arc, LockCell},
};

use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::setup::BootstrapSetup;
use crate::kernel::execution_host::catch_unwind;
use alloc::format;
use core::any::TypeId;
use core::mem;
type SelectedMailbox<'a> = (Cow<'a, MailboxKind>, (CapacityLimit, CapacityLimit), PushTimeout);

/// Outcome of resolving a dispatcher name across `DispatchSettings` and
/// `Dispatchers`.
pub(super) enum DispatcherLookup<'a> {
  Configured(&'a str),
  Undefined,
  Broken(DispatchResolutionError),
}

/// The mailbox and stash capacities an actor's mailbox was built with, and the mailbox.
pub(super) type BuiltMailbox = ((CapacityLimit, CapacityLimit), Arc<Mailbox<ActorCell>>);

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
  BTreeMap<String, (usize, Throughput)>,
  BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>,
  Option<DefaultExecutorFallback>,
);

/// Where a mailbox runs among its system's pools: the slot of its executor,
/// the throughput of its runs, and whether the executor is its own.
type PoolPlace = (usize, Throughput, bool);

impl SharedTables {
  /// Installs the dispatcher registry from `setup`.
  ///
  /// # Panics
  ///
  /// Panics when an alias of the default dispatcher leads to the empty name,
  /// which names no dispatcher: Pekko's `defaultGlobalDispatcher` throws
  /// `ConfigurationException` when the system starts.
  pub(super) fn apply_dispatch_setup(&self, setup: &ActorSystemSetup, waits: bool) {
    let mut dispatchers = setup.get::<Dispatchers>().cloned().unwrap_or_default();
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
      .and_then(|registration| registration.interceptor.as_ref().map(Arc::clone));
    let mut bootstrap_executor = None;
    if let Some(context) = context {
      let executor = Arc::new(ExecutionContextExecutor::new(Arc::clone(context)));
      bootstrap_executor = Some(Arc::clone(&executor));
      dispatchers = dispatchers.with_executor(&default, executor, Throughput::new(DEFAULT_THROUGHPUT));
      if let Some(interceptor) = prior_default_interceptor {
        dispatchers = dispatchers.with_interceptor(&default, interceptor);
      }
    }
    self.install_dispatchers(dispatchers, bootstrap_executor.is_some(), prior_default_factory, waits);
    if let Some(executor) = bootstrap_executor {
      if let Some(pool) = self.manual.pool() {
        pool.set_default_execution_context(executor);
      }
    }
  }

  /// Returns the dispatcher an actor that names none runs on when the system
  /// has `dispatchers`: the default id, or the dispatcher an alias of it in
  /// the system's `DispatchSettings` leads to, as
  /// [`resolve_dispatcher_id_in`](Self::resolve_dispatcher_id_in) resolves
  /// it once `dispatchers` is installed. An alias that leads nowhere leaves
  /// the default id, which creation then refuses.
  fn default_dispatcher_under(&self, dispatchers: &Dispatchers) -> String {
    self.inner.with(|s| {
      match s
        .dispatch_settings
        .resolve_dispatcher_with_fallback(DEFAULT_DISPATCHER_ID, |target| dispatchers.has_dispatcher(target))
      {
        | Ok(Some((resolved, _))) => resolved.to_string(),
        | Ok(None) | Err(_) => DEFAULT_DISPATCHER_ID.to_string(),
      }
    })
  }

  /// Returns the built-in default throughput for Pekko's built-in
  /// `internal-dispatcher` (5) and `default-blocking-io-dispatcher` (1)
  /// (`reference.conf:643-676`).
  fn builtin_default_throughput(terminal: &str) -> Option<Throughput> {
    match classify_dispatcher_ref(Some(terminal)) {
      | d @ (DispatcherRef::Internal | DispatcherRef::BlockingIo) => match DispatcherLookupVerdict::verify(d, false) {
        | DispatcherLookupVerdict::Configured(throughput) => Some(Throughput::new(throughput)),
        | DispatcherLookupVerdict::NotConfigured => None,
      },
      | _ => None,
    }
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
  /// (`DispatcherSameAsParent`) against `parent`'s recorded dispatcher,
  /// matching `ActorRefProvider.scala:686-709`.
  pub(super) fn resolve_deployed_props(&self, props: Props, path: &ActorPath, parent: Option<&ActorRef>) -> Props {
    let (deploy, parent_dispatcher) = self.inner.with(|s| {
      let deploy = s.deployer.deployment_for(path);
      let parent_dispatcher =
        parent.and_then(|parent_ref| s.actors.get(&parent_ref.key()).and_then(|entry| entry.dispatcher_id.clone()));
      (deploy, parent_dispatcher)
    });
    match deploy {
      | Some(deploy) => deploy.applied_props_with_parent(props, parent_dispatcher.as_deref()),
      | None => Self::apply_parent_inheritance(props, parent_dispatcher.as_deref()),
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
    let deploy = self.inner.with(|s| s.deployer.deployment_for(path));
    match deploy {
      | Some(deploy) => deploy.applied_props_with_parent(props, parent_dispatcher),
      | None => Self::apply_parent_inheritance(props, parent_dispatcher),
    }
  }

  /// Resolves `..` (`DispatcherSameAsParent`) in `props` against `parent`'s
  /// recorded dispatcher without looking up a deployment section.
  #[cfg(feature = "test-support")]
  pub(super) fn resolve_inherited_props(&self, props: Props, parent: Option<&ActorRef>) -> Props {
    let parent_dispatcher = self.inner.with(|s| {
      parent.and_then(|parent_ref| s.actors.get(&parent_ref.key()).and_then(|entry| entry.dispatcher_id.clone()))
    });
    Self::apply_parent_inheritance(props, parent_dispatcher.as_deref())
  }

  fn apply_parent_inheritance(props: Props, parent_dispatcher: Option<&str>) -> Props {
    if props.has_router() {
      return props;
    }
    match DispatcherSelection::resolve_for_actor(
      false,
      DispatcherRef::NotGiven,
      classify_dispatcher_ref(props.dispatcher()),
    ) {
      | DispatcherSelection::FromParent => props.with_dispatcher(parent_dispatcher.unwrap_or(DEFAULT_DISPATCHER_ID)),
      | _ => props,
    }
  }

  /// Returns the dispatcher `id` names, following aliases, with the
  /// throughput of its mailboxes (`Dispatchers.lookup`).
  pub(crate) fn lookup_dispatcher(&self, id: &str) -> Result<MessageDispatcher, String> {
    self.inner.with(|s| match Self::resolve_dispatcher_id_in(s, id) {
      | DispatcherLookup::Configured(terminal) => {
        let kind = s.dispatchers.kind_of(terminal);
        let throughput = s
          .pool_slots
          .get(terminal)
          .map(|(_, throughput)| *throughput)
          .or_else(|| {
            (s.pinned_factories.contains_key(terminal)
              || (s.default_executor_factory.as_ref().is_some_and(|(_, _, pinned)| pinned.is_some())
                && kind == Some(DispatcherKind::Pinned)))
            .then(|| Throughput::new(u32::MAX))
          })
          .unwrap_or_else(|| fallback_throughput(s, terminal, kind, Self::builtin_default_throughput(terminal)));
        Ok(MessageDispatcher::new(terminal.to_string(), throughput))
      },
      | DispatcherLookup::Undefined => Err(format!("Dispatcher [{id}] not configured")),
      | DispatcherLookup::Broken(error) => Err(error.to_string()),
    })
  }

  fn pinned_factory_in(
    s: &ExecutorState,
    terminal: &str,
    has_slot: bool,
    kind: Option<DispatcherKind>,
  ) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    s.pinned_factories.get(terminal).cloned().or_else(|| {
      (!has_slot && kind == Some(DispatcherKind::Pinned))
        .then(|| s.default_executor_factory.as_ref().and_then(|(_, _, pinned)| pinned.as_ref().map(Arc::clone)))
        .flatten()
    })
  }

  /// Returns the execution context of the dispatcher `id` names, following
  /// aliases (`AbstractDispatcher.scala:142, 208-218`). A pinned
  /// dispatcher creates a fresh dedicated single-thread lazy executor per
  /// lookup (`Dispatchers.scala:395-404`, #154).
  pub(crate) fn execution_context_of(&self, id: &str) -> Result<Arc<dyn TaskExecutor>, String> {
    let terminal = self.lookup_dispatcher(id)?.id().to_string();
    let is_default = terminal == self.lookup_dispatcher(DEFAULT_DISPATCHER_ID)?.id();
    let (
      kind,
      existing_slot,
      pinned_factory,
      shutdown_timeout,
      default_fallback,
      fallback_throughput,
      effective_settings,
    ) = self.inner.with(|s| {
      let kind = s.dispatchers.kind_of(terminal.as_str());
      let existing_slot = s.pool_slots.get(terminal.as_str()).map(|(slot, _)| *slot);
      let pinned_factory = Self::pinned_factory_in(s, terminal.as_str(), existing_slot.is_some(), kind);
      let shutdown_timeout = s.dispatchers.shutdown_timeout_of(terminal.as_str());
      let fallback_throughput =
        fallback_throughput(s, terminal.as_str(), kind, Self::builtin_default_throughput(terminal.as_str()));
      let effective_settings = effective_executor_settings(s, terminal.as_str());
      let default_fallback =
        s.default_executor_factory.as_ref().map(|(factory, _, _)| (Arc::clone(factory), fallback_throughput));
      (kind, existing_slot, pinned_factory, shutdown_timeout, default_fallback, fallback_throughput, effective_settings)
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
      | ExecutionContextTarget::CallingThread => Ok(Arc::new(self.dispatcher_execution_context.on_calling_thread())),
      | ExecutionContextTarget::DefaultContext => Ok(self.execution_context()),
      | ExecutionContextTarget::ExistingSlot => {
        Ok(Arc::new(self.dispatcher_execution_context.on_slot(existing_slot.expect("ExistingSlot implies a slot"))))
      },
      | ExecutionContextTarget::BuiltinFallbackSlot | ExecutionContextTarget::DefaultFallbackSlot => {
        let (factory, throughput) = if target == ExecutionContextTarget::BuiltinFallbackSlot {
          (builtin_factory.expect("BuiltinFallbackSlot implies a built-in factory"), fallback_throughput)
        } else {
          default_fallback.expect("DefaultFallbackSlot implies a default factory")
        };
        let slot = self
          .ensure_fallback_pool(
            pool.expect("fallback implies a pool"),
            terminal,
            factory,
            throughput,
            effective_settings,
          )
          .0;
        Ok(Arc::new(self.dispatcher_execution_context.on_slot(slot)))
      },
      | ExecutionContextTarget::PinnedDedicated => {
        let Some(factory) = pinned_factory else {
          return Err(format!("Dispatcher [{id}] has no executor to run tasks on"));
        };
        let name = format!("{}-{terminal}", self.root.root().address().system());
        let dispatcher = LazyDispatcherExecutor::pinned(name, factory, shutdown_timeout, self.active_scheduler_weak());
        Ok(Arc::new(self.dispatcher_execution_context.on_pinned(dispatcher)))
      },
      | ExecutionContextTarget::NoExecutor => Err(format!("Dispatcher [{id}] has no executor to run tasks on")),
    }
  }

  /// Returns the boundary's dedicated executor factory for a built-in
  /// non-default dispatcher (`INTERNAL_DISPATCHER_ID` or
  /// `DEFAULT_BLOCKING_IO_DISPATCHER_ID`), if any.
  fn builtin_factory_for(&self, terminal: &str) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    match classify_dispatcher_ref(Some(terminal)) {
      | DispatcherRef::Internal => self.boundary.internal_dispatcher_executor_factory(),
      | DispatcherRef::BlockingIo => self.boundary.blocking_io_dispatcher_executor_factory(),
      | _ => None,
    }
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
    if let Some((pool, slots, pinned, default_fallback)) = pool {
      let previous = self.inner.with(|s| {
        (
          mem::replace(&mut s.pool_slots, slots),
          mem::replace(&mut s.pinned_factories, pinned),
          mem::replace(&mut s.default_executor_factory, default_fallback),
        )
      });
      drop(previous);
      if pool.has_default_executor() {
        self.dispatcher_execution_context.mark_pool_backed();
      }
      self.manual.install_pool(pool);
    }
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
        || self.boundary.blocking_io_dispatcher_executor_factory().is_some());
    if registrations.is_empty() && !has_builtin_boundary_factory {
      return None;
    }
    let gate = self.self_handle.clone();
    assert!(waits, "a system whose dispatchers have executors needs DispatcherPrerequisites in its setup");
    let system = self.root.root().address().system().to_string();
    let lazy = |id: &str,
                factory: &Arc<dyn DispatcherExecutorFactory>,
                interceptor: Option<Arc<dyn MessageDispatcherInterceptor>>| {
      LazyDispatcherExecutor::intercepted(
        format!("{system}-{id}"),
        Arc::clone(factory),
        dispatchers.shutdown_timeout_of(id),
        self.active_scheduler_weak(),
        interceptor,
      )
    };
    let mut executors: Vec<Arc<LazyDispatcherExecutor>> = Vec::new();
    let mut slots = BTreeMap::new();
    let pinned: BTreeMap<String, Arc<dyn DispatcherExecutorFactory>> = registrations
      .iter()
      .filter(|registration| registration.pinned)
      .map(|registration| (registration.id.clone(), Arc::clone(&registration.factory)))
      .collect();
    for registration in registrations.iter().filter(|registration| !registration.pinned) {
      slots.insert(registration.id.clone(), (executors.len(), registration.throughput));
      executors.push(lazy(&registration.id, &registration.factory, registration.interceptor.clone()));
    }
    // The work of no mailbox, such as the user guardian's turns, runs where
    // an actor that names no dispatcher runs (#1630). When that resolved
    // default is a built-in dispatcher (`internal-dispatcher` or
    // `default-blocking-io-dispatcher`) without an explicit registration,
    // materialize its boundary executor so guardian `Supervise` tasks dispatch
    // to it instead of waiting on the manual queue.
    let default_id = self.default_dispatcher_under(dispatchers);
    if !slots.contains_key(default_id.as_str())
      && Self::inherits_default_executor(dispatchers.kind_of(default_id.as_str()))
    {
      if let Some(factory) = self.builtin_factory_for(default_id.as_str()) {
        let own = dispatchers
          .executor_settings_of(default_id.as_str())
          .into_iter()
          .chain(self.inner.with(|s| s.dispatch_settings.dispatcher_executor_settings(default_id.as_str())))
          .reduce(ExecutorSettings::with_fallback);
        let throughput = own
          .and_then(|s| s.throughput)
          .map(Throughput::new)
          .or_else(|| Self::builtin_default_throughput(default_id.as_str()))
          .unwrap_or(Throughput::new(MANUAL_THROUGHPUT));
        let effective = own
          .filter(ExecutorSettings::has_executor_overrides)
          .map(|own| builtin_executor_settings(default_id.as_str()).map_or(own, |b| own.with_fallback(b)));
        slots.insert(default_id.clone(), (executors.len(), throughput));
        executors.push(LazyDispatcherExecutor::with_settings(
          format!("{system}-{default_id}"),
          factory,
          effective,
          dispatchers.shutdown_timeout_of(default_id.as_str()),
          self.active_scheduler_weak(),
          None,
        ));
      }
    }
    let default_slot = slots.get(default_id.as_str()).map(|(slot, _)| *slot);
    let pinned_default = pinned
      .get(default_id.as_str())
      .map(|factory| Arc::from(factory.create_pinned(&format!("{system}-{default_id}"))));
    let default_fallback = registrations
      .iter()
      .find(|registration| !registration.pinned && registration.id == default_id)
      .map(|registration| {
        let pinned_factory =
          if bootstrap_context { prior_default_factory.clone() } else { Some(Arc::clone(&registration.factory)) };
        (Arc::clone(&registration.factory), registration.throughput, pinned_factory)
      });
    let ticket_gate = gate.clone();
    let ticket = Box::new(move |slot: usize| -> Ticket {
      let gate = ticket_gate.clone();
      Box::new(move || {
        if let Some(gate) = gate.upgrade() {
          Executor::run_pooled_ticket(&gate, slot);
        }
      })
    });
    let rejected = Box::new(move || {
      if let Some(gate) = gate.upgrade() {
        Executor::lend(&gate, |executor| {
          if let Some(pool) = executor.manual.pool() {
            pool.publish_once(executor.effective_context_id(), || executor.publish_rejected_registration());
          }
        });
      }
    });
    let pool = DispatcherPool::with_dispatchers(executors, default_slot, pinned_default, ticket, rejected);
    Some((pool, slots, pinned, default_fallback))
  }

  /// Runs the first runnable task of the executor `slot` of the pools, on a
  /// thread of that executor (#256).
  pub(super) fn run_ticket(&self, slot: usize) {
    let Some(_in_run) = super::executor_value::InRunGuard::try_enter(self) else {
      return;
    };
    self.fire_due_timers();
    match self.manual.pop_for(slot) {
      | Some(task) => {
        self.run_task(task, None);
      },
      | None => self.manual.park_ticket(slot),
    }
  }

  /// Publishes that an executor refused a mailbox twice, as Pekko's
  /// `Dispatcher.registerForExecution` publishes
  /// `Error(e, getClass.getName, getClass, "registerForExecution was rejected twice!")`.
  fn publish_rejected_registration(&self) {
    let error = Error::new(
      String::from("org.apache.pekko.dispatch.Dispatcher"),
      ACTOR_LOG_CLASS,
      "registerForExecution was rejected twice!",
    );
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(error.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&error);
    }
  }

  /// Returns whether a dispatcher of `kind` inherits the system's shared
  /// default executor fallback. `Manual`, `CallingThread`, and `Pinned`
  /// dispatchers never fall back to a shared pool.
  fn inherits_default_executor(kind: Option<DispatcherKind>) -> bool {
    !matches!(kind, Some(DispatcherKind::Manual | DispatcherKind::CallingThread | DispatcherKind::Pinned))
  }

  /// Returns whether `id` is configured either in `Dispatchers` or as a
  /// deployment `pool-dispatcher` section in `Deployer` (#1754).
  fn has_configured_dispatcher_in(state: &ExecutorState, id: &str) -> bool {
    state.dispatchers.has_dispatcher(id) || state.deployer.has_pool_dispatcher(id)
  }

  /// Resolves `id` against `DispatchSettings` (allowing alias chains to
  /// terminate at a dispatcher registered in `Dispatchers` or a deployment
  /// `pool-dispatcher`) and then against `Dispatchers` / `Deployer` directly.
  fn resolve_dispatcher_id_in<'a>(state: &'a ExecutorState, id: &'a str) -> DispatcherLookup<'a> {
    match state
      .dispatch_settings
      .resolve_dispatcher_with_fallback(id, |target| Self::has_configured_dispatcher_in(state, target))
    {
      | Ok(Some((resolved, _))) => return DispatcherLookup::Configured(resolved),
      | Ok(None) => {},
      | Err(error) => return DispatcherLookup::Broken(error),
    }
    if Self::has_configured_dispatcher_in(state, id) {
      DispatcherLookup::Configured(id)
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

  /// Resolves the dispatcher a recipe names for verification.
  ///
  /// An explicit empty name first resolves the raw empty key of the
  /// system's `DispatchSettings`, so a definition or alias registered
  /// under the empty key takes precedence even when the default id is
  /// broken. Only when the empty key is undefined does the name fall
  /// back to the default id, which is the port's treatment of "no
  /// dispatcher". An omitted name uses the default id directly. The
  /// capacity resolution still receives the raw name, so this check
  /// never changes which capacities a valid recipe selects.
  pub(super) fn lookup_dispatcher_in<'a>(state: &'a ExecutorState, id: Option<&'a str>) -> DispatcherLookup<'a> {
    match id {
      | None => Self::resolve_dispatcher_id_in(state, DEFAULT_DISPATCHER_ID),
      | Some(id) if id.is_empty() => {
        match state
          .dispatch_settings
          .resolve_dispatcher_with_fallback(id, |target| Self::has_configured_dispatcher_in(state, target))
        {
          | Ok(Some((resolved, _))) => DispatcherLookup::Configured(resolved),
          | Err(error) => DispatcherLookup::Broken(error),
          | Ok(None) => Self::resolve_dispatcher_id_in(state, DEFAULT_DISPATCHER_ID),
        }
      },
      | Some(id) => Self::resolve_dispatcher_id_in(state, id),
    }
  }

  /// Returns the kind of the dispatcher `id` names. An alias that leads to
  /// the calling-thread dispatcher is followed to it (#259); any other name
  /// keeps the kind of the name itself, as before, so that an alias to a
  /// dispatcher the settings define reads as the default one.
  #[cfg(feature = "test-support")]
  pub(super) fn dispatcher_kind_in(state: &ExecutorState, id: Option<&str>) -> Option<DispatcherKind> {
    let resolved = match Self::lookup_dispatcher_in(state, id) {
      | DispatcherLookup::Configured(terminal) => state.dispatchers.kind_of(terminal),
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

  /// Builds the outer `ConfigurationException` matching
  /// `ActorRefProvider.scala:723-725` with `inner` attached as its source.
  pub(super) fn configuration_problem(
    path: &ActorPath,
    dispatcher: &str,
    mailbox: &str,
    inner: String,
  ) -> ConfigurationException {
    ConfigurationException::with_source(
      format!("configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]"),
      ConfigurationException::new(inner),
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
  /// creation is refused with a `ConfigurationException` that keeps the
  /// thrown value as its cause (`ActorRefProvider.scala:720-725`).
  pub(super) fn refuse_queue(problem: String, payload: PanicPayload) -> ConfigurationException {
    ConfigurationException::with_thrown(problem, ErrorCause::from_payload(payload))
  }

  /// Verifies the configuration of a creation at `path`, in Pekko's
  /// order: the dispatcher, then the mailbox, then a router left to be
  /// taken from a deployment that names none.
  pub(super) fn verify_configuration(&self, props: &Props, path: &ActorPath) -> Result<(), ConfigurationException> {
    self.inner.with(|s| {
      let routee = props.dispatcher();
      let routee_name = routee.unwrap_or(DEFAULT_DISPATCHER_ID);
      let mailbox = props.mailbox();
      let mailbox_name = Self::effective_mailbox(mailbox);
      let head = props
        .router()
        .map(|router| router.router_dispatcher.as_deref())
        .or_else(|| props.group_router().map(|group| group.router_dispatcher.as_deref()))
        .or_else(|| props.router_from_config().map(|from_config| from_config.router_dispatcher.as_deref()))
        .or_else(|| props.custom_router().map(|_| None));
      if props.group_router().is_none() {
        match Self::lookup_dispatcher_in(s, routee) {
          | DispatcherLookup::Configured(_) => {},
          | DispatcherLookup::Undefined => {
            let target = if head.is_some() { "routees of" } else { "path" };
            return Err(ConfigurationException::new(format!(
              "Dispatcher [{routee_name}] not configured for {target} {path}"
            )));
          },
          | DispatcherLookup::Broken(error) => {
            return Err(Self::configuration_problem(path, routee_name, mailbox_name, error.to_string()));
          },
        }
      }
      if let Some(head) = head {
        Self::verify_router_dispatcher(s, head, routee, mailbox_name, path)?;
      }
      if !Self::has_mailbox_in(s, mailbox) {
        let mailbox = mailbox.unwrap_or_default();
        return Err(Self::configuration_problem(
          path,
          Self::effective_dispatcher(routee),
          mailbox,
          format!("Mailbox Type [{mailbox}] not configured"),
        ));
      }
      if let Some(head) = head {
        let head = Some(head.unwrap_or(DEFAULT_DISPATCHER_ID));
        Self::verify_mailbox_configuration(s, head, mailbox, None, path)?;
      }
      if props.group_router().is_none() {
        Self::verify_mailbox_configuration(s, routee, mailbox, props.mailbox_requirement(), path)?;
      }
      if props.router_from_config().is_some() {
        return Err(Self::missing_router_configuration(path, head.flatten(), routee, mailbox_name));
      }
      Ok(())
    })
  }

  fn verify_mailbox_configuration(
    state: &ExecutorState,
    dispatcher: Option<&str>,
    mailbox: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    path: &ActorPath,
  ) -> Result<(), ConfigurationException> {
    Self::select_actor_mailbox(state, dispatcher, mailbox, requirement).map(|_| ()).map_err(|error| {
      Self::configuration_problem(path, Self::effective_dispatcher(dispatcher), Self::effective_mailbox(mailbox), error)
    })
  }

  pub(super) fn build_actor_mailbox(
    &self,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    deferred: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    self.build_placed_mailbox(dispatcher, mailbox_name, requirement, deferred, false)
  }

  /// Builds the mailbox of an actor of `dispatcher`, run on that
  /// dispatcher's executor when it has one: the shared one of a pool, or
  /// one of its own for a pinned dispatcher (#256).
  fn build_placed_mailbox(
    &self,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    deferred: bool,
    attached: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let (capacities, kind, push_timeout, pool, pinned, fallback, builtin_fallback, manual_throughput, calling_thread) =
      self.inner.with(|s| {
        let (kind, capacities, push_timeout) = Self::select_actor_mailbox(s, dispatcher, mailbox_name, requirement)
          .unwrap_or_else(|error| panic!("{error}"));
        let (pool, pinned, fallback, builtin_fallback, manual_throughput, calling_thread) =
          match Self::lookup_dispatcher_in(s, dispatcher) {
            | DispatcherLookup::Configured(terminal) => {
              let kind = s.dispatchers.kind_of(terminal);
              let pool = s.pool_slots.get(terminal).copied();
              let pinned = Self::pinned_factory_in(s, terminal, pool.is_some(), kind)
                .map(|factory| (terminal.to_string(), factory));
              let fallback_throughput =
                fallback_throughput(s, terminal, kind, Self::builtin_default_throughput(terminal));
              let effective_settings = effective_executor_settings(s, terminal);
              let builtin_ref = classify_dispatcher_ref(Some(terminal));
              let can_fallback = pool.is_none() && pinned.is_none() && Self::inherits_default_executor(kind);
              let fallback = can_fallback
                .then(|| {
                  s.default_executor_factory.as_ref().map(|(factory, _, _)| {
                    (terminal.to_string(), Arc::clone(factory), fallback_throughput, effective_settings)
                  })
                })
                .flatten();
              let builtin_fallback = (can_fallback
                && matches!(builtin_ref, DispatcherRef::Internal | DispatcherRef::BlockingIo))
              .then(|| (terminal.to_string(), builtin_ref, fallback_throughput, effective_settings));
              let manual_throughput = fallback_throughput;
              let calling_thread = kind == Some(DispatcherKind::CallingThread);
              (pool, pinned, fallback, builtin_fallback, manual_throughput, calling_thread)
            },
            | _ => (None, None, None, None, Throughput::new(MANUAL_THROUGHPUT), false),
          };
        (
          capacities,
          kind.into_owned(),
          push_timeout,
          pool,
          pinned,
          fallback,
          builtin_fallback,
          manual_throughput,
          calling_thread,
        )
      });
    if let (Some((id, factory)), Some(pool)) = (pinned, self.manual.pool()) {
      let system = self.root.root().address().system().to_string();
      let executor: Arc<dyn DispatcherExecutor> = Arc::from(factory.create_pinned(&format!("{system}-{id}")));
      let slot = pool.add(executor);
      let place = Some((slot, Throughput::new(u32::MAX), true));
      let built = self.build_mailbox_with_timeout(
        (capacities, push_timeout),
        kind,
        deferred,
        attached,
        place,
        Throughput::new(MANUAL_THROUGHPUT),
        false,
      );
      if built.is_err() {
        pool.remove(slot);
      }
      return built;
    }
    let resolved_fallback = match (builtin_fallback, fallback) {
      | (Some((id, _, throughput, settings)), default_fb) => self
        .builtin_factory_for(&id)
        .or_else(|| default_fb.map(|(_, factory, _, _)| factory))
        .map(|factory| (id, factory, throughput, settings)),
      | (None, default_fb) => default_fb,
    };
    let place = match (pool, resolved_fallback, self.manual.pool()) {
      | (Some((slot, throughput)), _, _) => Some((slot, throughput, false)),
      | (None, Some((id, factory, throughput, settings)), Some(dispatcher_pool)) => {
        Some(self.ensure_fallback_pool(dispatcher_pool, id, factory, throughput, settings))
      },
      | _ => None,
    };
    self.build_mailbox_with_timeout(
      (capacities, push_timeout),
      kind,
      deferred,
      attached,
      place,
      manual_throughput,
      calling_thread,
    )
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
      self.active_scheduler_weak(),
      None,
    );
    let slot = pool.add_dispatcher(dispatcher);
    let (chosen, duplicate) = self.inner.with(|s| {
      if let Some(&existing) = s.pool_slots.get(&id) {
        (existing, true)
      } else {
        s.pool_slots.insert(id, (slot, throughput));
        ((slot, throughput), false)
      }
    });
    if duplicate {
      pool.remove(slot);
    }
    (chosen.0, chosen.1, false)
  }

  /// Builds a mailbox of `kind`. The queue of an `attached` actor is built
  /// later, in its guardian's turn ([`UnstartedQueue`]). The mailbox runs on
  /// the executor `pool` names, with its throughput, or by hand when it
  /// names none.
  pub(super) fn build_mailbox_for(
    &self,
    capacities: (CapacityLimit, CapacityLimit),
    kind: MailboxKind,
    deferred: bool,
    attached: bool,
    pool: Option<PoolPlace>,
    calling_thread: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    self.build_mailbox_with_timeout(
      (capacities, PushTimeout::DEFAULT),
      kind,
      deferred,
      attached,
      pool,
      Throughput::new(MANUAL_THROUGHPUT),
      calling_thread,
    )
  }

  #[allow(clippy::too_many_arguments)]
  fn build_mailbox_with_timeout(
    &self,
    (mut capacities, push_timeout): ((CapacityLimit, CapacityLimit), PushTimeout),
    kind: MailboxKind,
    deferred: bool,
    attached: bool,
    pool: Option<PoolPlace>,
    manual_throughput: Throughput,
    calling_thread: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let bounded_capacity = match capacities.0 {
      | CapacityLimit::Limited(bound) => bound.get(),
      | CapacityLimit::Unlimited => DEFAULT_BOUNDED_MAILBOX_CAPACITY,
    };
    match &kind {
      | MailboxKind::Bounded | MailboxKind::BoundedDeque | MailboxKind::BoundedControlAware => {
        if capacities.0 == CapacityLimit::Unlimited {
          capacities.0 = CapacityLimit::from_count(DEFAULT_BOUNDED_MAILBOX_CAPACITY);
        }
      },
      | MailboxKind::Unbounded
      | MailboxKind::UnboundedDeque
      | MailboxKind::UnboundedControlAware
      | MailboxKind::Logger => {
        capacities.0 = CapacityLimit::Unlimited;
      },
      | MailboxKind::Custom(_, _) => {},
    }
    let is_logger_queue = matches!(kind, MailboxKind::Logger);
    let has_bounded_deque = matches!(
      kind,
      MailboxKind::Bounded | MailboxKind::BoundedDeque | MailboxKind::Custom(_, MailboxSemantics::BoundedDeque)
    );
    let control = Arc::clone(&self.control_messages);
    let locks = Arc::clone(&self.locks);
    let build = move || Self::new_queue(&kind, bounded_capacity, push_timeout, &control, &*locks);
    let (queue, unstarted) = if attached {
      let unstarted = Arc::new(UnstartedQueue::new(Box::new(build)));
      (Arc::clone(&unstarted) as Arc<dyn MessageQueue>, Some(unstarted))
    } else {
      (catch_unwind(build)?, None)
    };
    let limits = if calling_thread {
      RunLimits::calling_thread()
    } else {
      RunLimits::new(pool.map_or(manual_throughput, |(_, throughput, _)| throughput))
    };
    let mailbox =
      Mailbox::for_actor(queue, limits, &*self.locks, Arc::downgrade(&self.manual), self.dead_letter_route());
    let mailbox = match unstarted {
      | Some(unstarted) => mailbox.with_unstarted_queue(unstarted),
      | None => mailbox,
    };
    let mailbox = match pool {
      | Some((slot, _, true)) => mailbox.with_pinned_slot(slot),
      | place => mailbox.with_pool_slot(place.map(|(slot, _, _)| slot)),
    };
    Ok((capacities, self.finish_mailbox(mailbox, deferred, is_logger_queue, has_bounded_deque)))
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
    match kind {
      | MailboxKind::Unbounded | MailboxKind::UnboundedDeque => Arc::new(UnboundedQueue::new(locks)),
      | MailboxKind::Bounded | MailboxKind::BoundedDeque => match push_timeout {
        | PushTimeout::Immediate => Arc::new(BoundedQueue::new(bounded_capacity, locks)),
        | PushTimeout::Finite(_) | PushTimeout::Infinite => {
          Arc::new(BlockingBoundedQueue::with_push_timeout(bounded_capacity, push_timeout, locks))
        },
      },
      | MailboxKind::UnboundedControlAware => {
        let table = Arc::clone(control);
        Arc::new(ControlAwareQueue::new(
          move |message| table.with(|table| table.contains(&message.payload_type_id())),
          locks,
        ))
      },
      | MailboxKind::BoundedControlAware => {
        let table = Arc::clone(control);
        Arc::new(BoundedControlAwareQueue::with_push_timeout(
          bounded_capacity,
          push_timeout,
          move |message| table.with(|table| table.contains(&message.payload_type_id())),
          locks,
        ))
      },
      | MailboxKind::Logger => Arc::new(LoggerQueue::new(locks)),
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
    let weak_shared = self.self_shared();
    let refused_system_route: Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync> =
      Arc::new(move |message, recipient| {
        if let Some(shared) = weak_shared.upgrade() {
          shared.route_closed_system_message(message, recipient);
        } else {
          fallback_closed_system_message(message);
        }
      });
    let mailbox = mailbox
      .with_deferred_start(deferred)
      .with_reservations(Arc::clone(&self.reservations))
      .with_refused_system_route(refused_system_route)
      .with_logger_queue(is_logger_queue)
      .with_bounded_deque(has_bounded_deque);
    Arc::new(mailbox)
  }

  /// Builds the mailbox of an actor created through `origin`. An attached
  /// actor waits with an unstarted queue, and its guardian builds the queue
  /// its mailbox type names in its turn, as `newCell` does inside `point`
  /// (`RepointableActorRef.scala:112-121`).
  pub(super) fn build_spawn_mailbox(
    &self,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    origin: SpawnOrigin,
  ) -> Result<BuiltMailbox, PanicPayload> {
    if origin != SpawnOrigin::Attach {
      return self.build_actor_mailbox(dispatcher, mailbox_name, requirement, origin.is_deferred());
    }
    self.build_placed_mailbox(dispatcher, mailbox_name, requirement, true, true)
  }

  fn select_actor_mailbox<'a>(
    state: &'a ExecutorState,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    actor_requirement: Option<&MailboxRequirement>,
  ) -> Result<SelectedMailbox<'a>, String> {
    let settings = &state.dispatch_settings;
    let (capacity, stash_capacity) = settings
      .resolve_capacities_with_fallback(dispatcher, mailbox_name, |target| {
        Self::has_configured_dispatcher_in(state, target)
      })
      .map_err(|error| error.to_string())?;
    let push_timeout = settings
      .resolve_push_timeout_with_fallback(dispatcher, mailbox_name, |target| {
        Self::has_configured_dispatcher_in(state, target)
      })
      .map_err(|error| error.to_string())?;
    let dispatcher_kind = dispatcher.and_then(|name| match Self::resolve_dispatcher_id_in(state, name) {
      | DispatcherLookup::Configured(terminal) => settings.dispatcher_mailbox_kind(terminal),
      | _ => None,
    });
    let dispatcher_requirement = match Self::lookup_dispatcher_in(state, dispatcher) {
      | DispatcherLookup::Configured(terminal) => settings.dispatcher_mailbox_requirement(
        terminal,
        state.dispatchers.kind_of(terminal) == Some(DispatcherKind::Balancing),
      )?,
      | _ => None,
    };
    let (kind, capacity, push_timeout) = settings.select_mailbox(
      mailbox_name,
      dispatcher_kind,
      actor_requirement,
      dispatcher_requirement,
      capacity,
      push_timeout,
    )?;
    Ok((kind, (capacity, stash_capacity), push_timeout))
  }
}

fn own_executor_settings(state: &ExecutorState, terminal: &str) -> Option<ExecutorSettings> {
  [
    state.dispatchers.executor_settings_of(terminal),
    state.dispatch_settings.dispatcher_executor_settings(terminal),
    state.deployer.pool_dispatcher_settings(terminal),
  ]
  .into_iter()
  .flatten()
  .reduce(ExecutorSettings::with_fallback)
}

fn builtin_executor_settings(terminal: &str) -> Option<ExecutorSettings> {
  match classify_dispatcher_ref(Some(terminal)) {
    | DispatcherRef::Internal => Some(
      ExecutorSettings::empty()
        .with_executor(ExecutorKind::ForkJoin)
        .with_parallelism_min(4)
        .with_parallelism_factor(1.0)
        .with_parallelism_max(64),
    ),
    | DispatcherRef::BlockingIo => {
      Some(ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(16))
    },
    | _ => None,
  }
}

fn resolved_default_executor_settings(state: &ExecutorState, terminal: &str) -> Option<ExecutorSettings> {
  let configured_default = state.dispatchers.default_id();
  let resolved_default = match SharedTables::resolve_dispatcher_id_in(state, configured_default) {
    | DispatcherLookup::Configured(resolved) => resolved,
    | _ => configured_default,
  };
  [
    (terminal != resolved_default).then(|| own_executor_settings(state, resolved_default)).flatten(),
    (terminal != configured_default && configured_default != resolved_default)
      .then(|| own_executor_settings(state, configured_default))
      .flatten(),
  ]
  .into_iter()
  .flatten()
  .reduce(ExecutorSettings::with_fallback)
}

fn effective_executor_settings(state: &ExecutorState, terminal: &str) -> Option<ExecutorSettings> {
  let own = own_executor_settings(state, terminal);
  let default_own = resolved_default_executor_settings(state, terminal);
  let has_override =
    own.is_some_and(|s| s.has_executor_overrides()) || default_own.is_some_and(|s| s.has_executor_overrides());
  if !has_override {
    return None;
  }
  [own, builtin_executor_settings(terminal), default_own]
    .into_iter()
    .flatten()
    .reduce(ExecutorSettings::with_fallback)
    .filter(ExecutorSettings::has_executor_overrides)
}

fn fallback_throughput(
  state: &ExecutorState,
  terminal: &str,
  kind: Option<DispatcherKind>,
  builtin: Option<Throughput>,
) -> Throughput {
  if !SharedTables::inherits_default_executor(kind) {
    return Throughput::new(MANUAL_THROUGHPUT);
  }
  Throughput::new(DefaultDispatcherPolicy::resolve_fallback_throughput(
    own_executor_settings(state, terminal).and_then(|s| s.throughput),
    builtin.map(Throughput::messages),
    resolved_default_executor_settings(state, terminal).and_then(|s| s.throughput),
    state.default_executor_factory.as_ref().map(|(_, t, _)| t.messages()),
    MANUAL_THROUGHPUT,
  ))
}
