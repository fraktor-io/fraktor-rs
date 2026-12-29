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

//! Dispatcher resolution, pool setup, and mailbox construction for
//! [`SharedTables`].

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_domain::dispatch::{
  DefaultDispatcherPolicy, DispatcherRef, DispatcherSelection, ExecutionContextTarget,
};
use fraktor_actor_port::{
  execution_context_id, execution_host, executor::ExecutorSettings, sync::LockFactory, DispatcherExecutorFactory,
  PanicPayload,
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
    deploy::{classify_dispatcher_ref, Deploy},
    dispatch_settings::{
      CapacityLimit, MailboxKind, MailboxSemantics, PushTimeout, DEFAULT_BOUNDED_MAILBOX_CAPACITY, DEFAULT_MAILBOX_ID,
    },
    error::ConfigurationError,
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
      DispatcherExecutorRegistration, DispatcherPool, ExecutionContextExecutor, HandOverFailure,
      LazyDispatcherExecutor, LazyDispatcherPrerequisites,
    },
    DispatcherKind, Dispatchers, MessageDispatcher, MessageDispatcherInterceptor, RunLimits, Throughput,
    ThroughputDeadline, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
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

mod default_executor_fallback;
mod dispatcher_instance;
mod fallback_settings;
mod given_context;
mod pinned_dispatcher_configurator;
mod plan;
mod slot_entrance;
mod startup_executors;
mod verify_configuration;

pub(super) use default_executor_fallback::DefaultExecutorFallback;
use default_executor_fallback::{executor_factory, names_executor};
pub(crate) use dispatcher_instance::DispatcherInstance;
use fallback_settings::fallback_settings;
pub(super) use fallback_settings::resolve_throughput_deadline;
use given_context::GivenContext;
pub(super) use pinned_dispatcher_configurator::PinnedDispatcherConfigurator;
use slot_entrance::SlotEntrance;
use startup_executors::builtin_factory;

pub(super) use plan::{ConfiguredDispatcher, DispatcherLookup, MailboxPlan};

/// A mailbox, and what it tells the cell of its actor.
pub(super) type BuiltMailbox = (CellSetup, Arc<Mailbox<ActorCell>>);

/// What makes the executor of each dispatcher in a table, by the ids.
type FactoriesById = BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>;

/// The pool of a system's dispatchers, the slot and throughput of each
/// dispatcher with an executor of its own, how to make the executor of each
/// actor of a pinned dispatcher, the default executor fallback for
/// config-only dispatchers (#256, #1753, #1754), and what the platform has for
/// the built-in ones.
type MadePool =
  (DispatcherPool, BTreeMap<String, DispatcherInstance>, FactoriesById, Option<DefaultExecutorFallback>, FactoriesById);

/// Where a mailbox runs among its system's pools: the slot of its executor,
/// the throughput of its runs, and whether the executor is its own.
pub(super) type PoolPlace = (usize, Throughput, bool);

/// The dispatcher a new mailbox is attached to.
enum MailboxPlace {
  /// The one in a slot of the pools, or none when a caller drives the mailbox.
  Pooled(Option<PoolPlace>),
  /// A calling-thread dispatcher.
  CallingThread(Arc<LazyDispatcherExecutor>),
}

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
    let registered = dispatchers
      .executor_registrations()
      .iter()
      .find(|registration| !registration.pinned && registration.id == default);
    // The dispatcher an alias of the default one leads to keeps an executor
    // of its own, as Pekko gives the default execution context only to a
    // dispatcher whose executor is the `default-executor`
    // (`DefaultExecutorServiceConfigurator`). A pinned default dispatcher
    // likewise keeps its dedicated pinned factory rather than taking the
    // bootstrap execution context (#1566). The context stays with the other
    // dispatchers, whose own sections decide.
    let context = setup.get::<BootstrapSetup>().and_then(|bootstrap| bootstrap.default_execution_context());
    let given = context.map(|context| {
      let registered = registered.map(|registration| Arc::clone(&registration.factory));
      let own = Self::default_registration(&dispatchers, &default)
        .map(|registration| Arc::clone(&registration.factory))
        .or_else(|| self.offered_default_factory());
      GivenContext {
        executor: Arc::new(ExecutionContextExecutor::new(Arc::clone(context), &*self.locks)),
        runs_default: DefaultDispatcherPolicy::allows_bootstrap_override(
          default == DEFAULT_DISPATCHER_ID,
          registered.is_some(),
          has_pinned,
          self.names_executor_under(&default, &dispatchers),
        ),
        registered,
        own,
      }
    });
    let runs_default = given.as_ref().filter(|given| given.runs_default).map(|given| Arc::clone(&given.executor));
    if let Some(given) = given.as_ref().filter(|given| given.runs_default) {
      let prior_default_interceptor = dispatchers.interceptor_of(&default);
      dispatchers = dispatchers.with_executor(&default, given.factory(), Throughput::new(DEFAULT_THROUGHPUT));
      if let Some(interceptor) = prior_default_interceptor {
        dispatchers = dispatchers.with_interceptor(&default, interceptor);
      }
    }
    let is_given = given.is_some();
    self.install_dispatchers(dispatchers, given, waits);
    if let Some((executor, pool)) = runs_default.zip(self.manual.pool()) {
      pool.set_default_execution_context(executor);
    }
    self.install_detour(is_given);
  }

  /// Returns whether the dispatcher `id` of a system with `dispatchers` shares an
  /// executor and names one other than the `default-executor`.
  fn names_executor_under(&self, id: &str, dispatchers: &Dispatchers) -> bool {
    if !Self::inherits_default_executor(dispatchers.kind_of(id)) {
      return false;
    }
    let settings = self.inner.with(|s| {
      dispatchers.resolve_executor_settings(id, id, |id| fallback_settings::configured_settings(self, s, id))
    });
    names_executor(&settings)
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
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the deployed router does not layer
  /// over the one of `props`.
  pub(super) fn resolve_deployed_props_with_parent_dispatcher(
    &self,
    props: Props,
    path: &ActorPath,
    parent_dispatcher: Option<&str>,
  ) -> Result<Props, ConfigurationError> {
    let deploy = self.deployer.deployment_for(path);
    Self::overridden_props(props, deploy, parent_dispatcher)
  }

  /// Applies `deploy` (when present) to `props` and resolves `..`
  /// (`DispatcherSameAsParent`) against `parent_dispatcher`, matching
  /// `ActorRefProvider.scala:686-709`.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the router of `deploy` does not layer
  /// over the one of `props` (`ActorRefProvider.scala:728-731`).
  pub(super) fn overridden_props(
    props: Props,
    deploy: Option<Deploy>,
    parent_dispatcher: Option<&str>,
  ) -> Result<Props, ConfigurationError> {
    match deploy {
      | Some(deploy) => deploy.applied_props_with_parent(props, parent_dispatcher),
      | None => Ok(Self::apply_parent_inheritance(props, parent_dispatcher)),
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
        self.throughput_in(s, terminal, kind).map(|throughput| MessageDispatcher::new(terminal.to_string(), throughput))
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
    let planned = self.inner.with(|s| {
      let kind = s.dispatchers.kind_of(terminal.as_str());
      let existing_slot = s.place_of(terminal.as_str()).map(|(slot, _)| slot);
      let pinned = self.pinned_configurator_in(s, terminal.as_str(), existing_slot.is_some(), kind)?;
      // A dispatcher with a slot has its executor and needs nothing to make one.
      let shared = match existing_slot {
        | Some(_) => None,
        | None => self.shared_factory_in(s, terminal.as_str(), kind)?,
      };
      let has_builtin = shared.is_some() && s.builtin_factories.contains_key(terminal.as_str());
      Ok::<_, String>((
        (kind, existing_slot, has_builtin),
        pinned,
        shared,
        fallback_settings(self, s, terminal.as_str(), kind),
        s.calling_thread_dispatcher(terminal.as_str()),
      ))
    });
    let ((kind, existing_slot, has_builtin), pinned, shared, (throughput, settings), caller) = planned?;
    let pool = self.manual.pool();
    let target = DefaultDispatcherPolicy::execution_context_target(
      kind.map(DispatcherKind::to_tag),
      is_default,
      existing_slot.is_some(),
      has_builtin,
      shared.is_some(),
      pool.is_some(),
    );
    match target {
      | ExecutionContextTarget::CallingThread => Ok(Some(self.dispatcher_execution_context.on_calling_thread(caller))),
      | ExecutionContextTarget::DefaultContext => Ok(None),
      | ExecutionContextTarget::ExistingSlot => {
        Ok(Some(self.shared_context(existing_slot.expect("ExistingSlot implies a slot"))))
      },
      | ExecutionContextTarget::BuiltinFallbackSlot | ExecutionContextTarget::DefaultFallbackSlot => {
        let factory = shared.expect("a fallback slot implies a factory");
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

  /// Returns the boundary's executor factories for the built-in dispatchers other
  /// than the default one. Their threads take their numbers from the counter of
  /// the system.
  fn builtin_factories(&self) -> FactoriesById {
    let numbers = self.platform().thread_factory().numbers();
    [INTERNAL_DISPATCHER_ID, DEFAULT_BLOCKING_IO_DISPATCHER_ID]
      .into_iter()
      .filter_map(|id| Some((id.to_string(), numbers.for_threads_of(builtin_factory(&*self.boundary, id)?))))
      .collect()
  }

  /// Returns the factory with which the boundary runs the actors of the default
  /// dispatcher, if it does.
  fn boundary_default_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.offered_default_factory().filter(|_| self.boundary.runs_default_dispatcher())
  }

  /// Returns the factory that the boundary has for the default dispatcher, also
  /// when a caller drives that dispatcher.
  fn offered_default_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    let factory = self.boundary.default_dispatcher_executor_factory();
    factory.map(|factory| self.platform().thread_factory().numbers().for_threads_of(factory))
  }

  /// Returns the shared executor that `dispatchers` register for `default_id`, the
  /// dispatcher that the default one resolves to, or else for the default one.
  fn default_registration<'a>(
    dispatchers: &'a Dispatchers,
    default_id: &str,
  ) -> Option<&'a DispatcherExecutorRegistration> {
    let shared = |id: &str| {
      dispatchers.executor_registrations().iter().find(|registration| !registration.pinned && registration.id == id)
    };
    let inherits = Self::inherits_default_executor(dispatchers.kind_of(default_id));
    shared(default_id).or_else(|| shared(DEFAULT_DISPATCHER_ID).filter(|_| inherits))
  }

  /// Installs the dispatcher registry that creation verifies against.
  fn install_dispatchers(&self, dispatchers: Dispatchers, given: Option<GivenContext>, waits: bool) {
    let pool = self.make_pool(&dispatchers, given, waits);
    let default_id = self.default_dispatcher_under(&dispatchers);
    self.dispatcher_execution_context.set_shutdown_timeout(dispatchers.shutdown_timeout_of(&default_id));
    let calling_thread = self.make_calling_thread_dispatchers(&dispatchers);
    let previous = self.inner.with(|s| mem::replace(&mut s.dispatchers, dispatchers));
    drop(previous);
    if let Some((pool, instances, pinned, default_fallback, builtin)) = pool {
      let previous = self.inner.with(|s| {
        (
          mem::replace(&mut s.dispatcher_instances, instances),
          mem::replace(&mut s.pinned_factories, pinned),
          mem::replace(&mut s.default_executor_factory, default_fallback),
          mem::replace(&mut s.builtin_factories, builtin),
        )
      });
      drop(previous);
      if let Some(dispatcher) = pool.default_slot().and_then(|slot| pool.dispatcher(slot)) {
        self.dispatcher_execution_context.install_default(dispatcher);
      }
      let entrance = arc_dyn(SlotEntrance::new(self.self_handle.clone()), |entrance| entrance);
      self.manual.install_pool(pool, entrance);
    }
    let default_caller = self.inner.with(|s| {
      for (id, dispatcher) in calling_thread {
        s.dispatcher_instances.entry(id).or_default().calling_thread = Some(dispatcher);
      }
      s.calling_thread_dispatcher(&default_id)
    });
    if let Some(dispatcher) = default_caller {
      self.dispatcher_execution_context.install_default_calling_thread(dispatcher);
    }
  }

  /// Makes each calling-thread dispatcher that no executor is registered for, as
  /// the `CallingThreadDispatcherConfigurator` makes its `instance`
  /// (`CallingThreadDispatcher.scala:340-346`).
  fn make_calling_thread_dispatchers(&self, dispatchers: &Dispatchers) -> Vec<(String, Arc<LazyDispatcherExecutor>)> {
    let system = self.root.root().address().system();
    dispatchers
      .calling_thread_dispatchers()
      .map(|(id, interceptor)| {
        let (name, prerequisites) = (format!("{system}-{id}"), self.lazy_dispatcher_prerequisites());
        (id.to_string(), LazyDispatcherExecutor::calling_thread(name, prerequisites, interceptor))
      })
      .collect()
  }

  /// What the system gives a dispatcher that it makes.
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
  fn make_pool(&self, dispatchers: &Dispatchers, given: Option<GivenContext>, waits: bool) -> Option<MadePool> {
    let registrations = dispatchers.executor_registrations();
    let builtin = if waits { self.builtin_factories() } else { FactoriesById::new() };
    let has_builtin_boundary_factory = waits && (!builtin.is_empty() || self.boundary_default_factory().is_some());
    if registrations.is_empty() && !has_builtin_boundary_factory && given.is_none() {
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
    let default_fallback = Self::default_registration(dispatchers, &default_id)
      .map(|registration| match &given {
        | Some(given) => given.fallback(registration.throughput),
        | None => DefaultExecutorFallback::own(Arc::clone(&registration.factory), registration.throughput),
      })
      .or_else(|| {
        let throughput = Throughput::new(DEFAULT_THROUGHPUT);
        // A system with a given context is not driven by hand, so a default
        // dispatcher that names an executor of its own gets the boundary's.
        given.as_ref().map(|given| given.fallback(throughput)).or_else(|| {
          let factory = self.boundary_default_factory().filter(|_| inherits_default)?;
          Some(DefaultExecutorFallback::own(factory, throughput))
        })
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
        let ds_settings = self.inner.with(|s| fallback_settings::configured_settings(self, s, builtin_id));
        let (throughput, effective) = dispatchers.resolve_fallback_settings(
          builtin_id,
          builtin_id,
          Self::builtin_default_throughput(builtin_id),
          fallback.map(|fallback| fallback.throughput.messages()),
          MANUAL_THROUGHPUT,
          |_| ds_settings,
        );
        let section = self.inner.with(|s| {
          dispatchers.resolve_executor_settings(builtin_id, &default_id, |id| {
            fallback_settings::configured_settings(self, s, id)
          })
        });
        // Only the default dispatcher gets the factory of the default one here. The
        // internal one gets it with its first mailbox.
        let own = builtin.get(builtin_id).or_else(|| fallback?.own.as_ref());
        let context = default_fallback.as_ref().and_then(|fallback| fallback.given.as_ref());
        if let Ok(factory) = executor_factory(builtin_id, &section, own, context).cloned() {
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
    Some((pool, instances, pinned, default_fallback, builtin))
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
      MailboxPlace::Pooled(pool),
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
    place: MailboxPlace,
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
      let mailbox = self.finish_mailbox(Self::with_place(mailbox, place), deferred, is_logger_queue, has_bounded_deque);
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
        execution_context_id()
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
    let mailbox = self.finish_mailbox(Self::with_place(mailbox, place), deferred, is_logger_queue, has_bounded_deque);
    mailbox.enter_table();
    Ok((CellSetup { capacities, wrong_queue: None }, mailbox))
  }

  /// Puts a new mailbox on its dispatcher.
  fn with_place(mailbox: Mailbox<ActorCell>, place: MailboxPlace) -> Mailbox<ActorCell> {
    match place {
      | MailboxPlace::CallingThread(dispatcher) => mailbox.with_calling_thread(&dispatcher),
      | MailboxPlace::Pooled(Some((slot, _, true))) => mailbox.with_pinned_slot(slot),
      | MailboxPlace::Pooled(place) => mailbox.with_pool_slot(place.map(|(slot, _, _)| slot)),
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
