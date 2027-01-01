// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The extensions of an actor system: creating them when the system starts,
//! registering them on request, and looking them up.

use alloc::{
  boxed::Box,
  collections::{btree_map::Entry, BTreeMap},
};
use core::{any::Any, mem, time::Duration};

use fraktor_actor_domain::extension::ExtensionCaller;
use fraktor_actor_port::{execution_host, sync::LockFactory};

use super::extension_reservation::ExtensionReservation;
use crate::kernel::actor::actor_system::coordinated_shutdown::{CoordinatedShutdown, CoordinatedShutdownId};
use crate::kernel::actor::actor_system::{weak_actor_system::WeakActorSystem, ActorSystem};
use crate::kernel::actor::extension::{
  ExtensionCreationTimeout, ExtensionEntry, ExtensionError, ExtensionId, ExtensionKey, ExtensionRegistrationMode,
  ExtensionStartup, ExtensionWaiter, PendingExtension,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::executor::{Executor, ShardBoundary};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use crate::kernel::UserValue;

struct ActorSystemExtensions {
  entries: LockCell<BTreeMap<ExtensionKey, ExtensionEntry>>,
  creation_timeout: Duration,
  setup: ActorSystemSetup,
}

/// The key of the typed adapter among the extensions of its system.
///
/// Mirrors the two `AdapterExtension`s of Pekko, which stand for one adapter.
/// `toTyped` asks the one of `internal/adapter/AdapterExtension.scala:25-34`,
/// which calls `ActorSystemAdapter.apply` (`ActorSystemAdapter.scala:145-159`),
/// which asks the one of `ActorSystemAdapter.scala:161-171`. The adapter is an
/// extension, so that its creation follows the rules of every other one.
/// Pekko's shortcut past the lookup, `ActorSystemImpl.typedSystem`
/// (`ActorSystem.scala:853`), has no counterpart.
struct AdapterKey;

type ImmediateExtension<E, S> = Option<(S, Result<Arc<<E as ExtensionId>::Ext>, ExtensionError>)>;

// The library_extension! macro links register_extension even in a binary
// that creates no actor system. The concrete lock and its execution host
// enter through the registry constructed by a running system.
pub(crate) trait ExtensionRegistry: Send + Sync {
  fn get(&self, key: &ExtensionKey) -> Option<ExtensionEntry>;
  fn access(&self, key: &ExtensionKey, caller: ExtensionCaller) -> Option<ExtensionEntry>;
  fn reserve(
    &self,
    key: &ExtensionKey,
    caller: ExtensionCaller,
    reentry: Option<ExtensionError>,
  ) -> Option<ExtensionEntry>;
  /// Puts `entry` in the place of a creation that still runs, and returns what the table has then.
  ///
  /// An earlier failure stays. The entry that came too late is dropped here, and the panic of its
  /// extension stays inside, so that it does not take the place of that failure. Only such an entry
  /// is dropped, so an ordinary registration does not enter the catcher of the host. The callers are
  /// generic, and a `UserValue` of their own would link the execution host into every binary that
  /// registers an extension.
  fn publish(&self, key: &ExtensionKey, entry: ExtensionEntry) -> ExtensionEntry;
  fn classic_caller(&self, executor: &Executor) -> ExtensionCaller;
  fn reserve_or_wait(
    &self,
    key: &ExtensionKey,
    caller: ExtensionCaller,
    mode: ExtensionRegistrationMode,
    reentry: Option<ExtensionError>,
  ) -> Result<Option<ExtensionEntry>, ExtensionError>;
  fn lookup_or_wait(
    &self,
    key: &ExtensionKey,
    caller: ExtensionCaller,
    mode: ExtensionRegistrationMode,
    fail_on_reentry: bool,
  ) -> Result<Option<ExtensionEntry>, ExtensionError>;
  /// The setup the system was created with.
  fn setup(&self) -> &ActorSystemSetup;
}

pub(super) enum ExtensionAccess {
  Owner(Arc<dyn ExtensionRegistry>),
  Adapter { extensions: Weak<dyn ExtensionRegistry>, instance: Box<dyn Any + Send + Sync> },
}

impl ExtensionAccess {
  pub(super) fn owned(setup: &ActorSystemSetup) -> Self {
    let creation_timeout = setup.get::<ExtensionCreationTimeout>().copied().unwrap_or_default();
    let registry: Box<dyn ExtensionRegistry> = Box::new(ActorSystemExtensions {
      entries: LockCell::new(SpinLockFactory.new_lock(), "ActorSystem::extensions", BTreeMap::new()),
      creation_timeout: creation_timeout.duration(),
      setup: setup.clone(),
    });
    Self::Owner(Arc::from(registry))
  }

  fn registry(&self) -> Option<Arc<dyn ExtensionRegistry>> {
    match self {
      | Self::Owner(extensions) => Some(Arc::clone(extensions)),
      | Self::Adapter { extensions, .. } => extensions.upgrade(),
    }
  }

  pub(super) fn downgrade(&self) -> Weak<dyn ExtensionRegistry> {
    match self {
      | Self::Owner(extensions) => Arc::downgrade(extensions),
      | Self::Adapter { extensions, .. } => extensions.clone(),
    }
  }
}

impl ExtensionRegistry for ActorSystemExtensions {
  fn get(&self, key: &ExtensionKey) -> Option<ExtensionEntry> {
    self.entries.with(|entries| entries.get(key).cloned())
  }

  fn access(&self, key: &ExtensionKey, caller: ExtensionCaller) -> Option<ExtensionEntry> {
    let (snapshot, displaced) = self.entries.with(|entries| {
      let entry = entries.get_mut(key)?;
      let displaced = entry.fail_reentry(caller);
      Some((entry.clone(), displaced))
    })?;
    if let Some(displaced) = displaced {
      displaced.notify_waiters(&snapshot);
    }
    Some(snapshot)
  }

  fn reserve(
    &self,
    key: &ExtensionKey,
    caller: ExtensionCaller,
    reentry: Option<ExtensionError>,
  ) -> Option<ExtensionEntry> {
    let (existing, displaced) = self.entries.with(|entries| match entries.entry(key.clone()) {
      | Entry::Occupied(mut entry) => {
        let displaced = entry.get_mut().fail_reentry(caller);
        (Some(entry.get().clone()), displaced)
      },
      | Entry::Vacant(slot) => {
        slot.insert(ExtensionEntry::creating(caller, reentry));
        (None, None)
      },
    });
    if let (Some(displaced), Some(outcome)) = (displaced, existing.as_ref()) {
      displaced.notify_waiters(outcome);
    }
    existing
  }

  fn publish(&self, key: &ExtensionKey, entry: ExtensionEntry) -> ExtensionEntry {
    let (stored, displaced, refused) = self.entries.with(|entries| match entries.entry(key.clone()) {
      | Entry::Vacant(slot) => (slot.insert(entry).clone(), None, None),
      | Entry::Occupied(mut slot) if matches!(slot.get(), ExtensionEntry::Creating { .. }) => {
        let displaced = slot.insert(entry);
        (slot.get().clone(), Some(displaced), None)
      },
      | Entry::Occupied(slot) => (slot.get().clone(), None, Some(entry)),
    });
    if let Some(displaced) = displaced {
      displaced.notify_waiters(&stored);
    }
    if let Some(refused) = refused {
      drop(UserValue::new(refused));
    }
    stored
  }

  fn classic_caller(&self, executor: &Executor) -> ExtensionCaller {
    ExtensionCaller::Classic(executor.effective_context_id())
  }

  fn reserve_or_wait(
    &self,
    key: &ExtensionKey,
    caller: ExtensionCaller,
    mode: ExtensionRegistrationMode,
    reentry: Option<ExtensionError>,
  ) -> Result<Option<ExtensionEntry>, ExtensionError> {
    match self.reserve(key, caller, reentry) {
      | Some(ExtensionEntry::Creating { pending, .. }) if !caller.reenters(pending.owner()) => {
        let waiter = self.creation_waiter(mode, caller, pending.owner());
        self.wait_for_entry(key, &pending, waiter)
      },
      | existing => Ok(existing),
    }
  }

  fn lookup_or_wait(
    &self,
    key: &ExtensionKey,
    caller: ExtensionCaller,
    mode: ExtensionRegistrationMode,
    fail_on_reentry: bool,
  ) -> Result<Option<ExtensionEntry>, ExtensionError> {
    let entry = if fail_on_reentry { self.access(key, caller) } else { self.get(key) };
    match entry {
      | Some(ExtensionEntry::Creating { pending, .. }) if !caller.reenters(pending.owner()) => {
        let waiter = self.creation_waiter(mode, caller, pending.owner());
        self.wait_for_entry(key, &pending, waiter)
      },
      | existing => Ok(existing),
    }
  }

  fn setup(&self) -> &ActorSystemSetup {
    &self.setup
  }
}

impl Drop for ActorSystemExtensions {
  /// Drops the adapter after the extensions, which may use it as they go.
  ///
  /// Each of them goes by itself, and its panic stays inside. Pekko leaves them to the garbage
  /// collector (`ActorSystem.scala:1202`), which fails nobody.
  fn drop(&mut self) {
    let mut entries = DropOneByOne(self.entries.with(mem::take));
    let adapter = DropOneByOne(entries.remove(&ExtensionKey::of_type::<AdapterKey>()));
    drop(entries);
    drop(adapter);
  }
}

impl ActorSystemExtensions {
  fn creation_waiter(
    &self,
    mode: ExtensionRegistrationMode,
    caller: ExtensionCaller,
    owner: ExtensionCaller,
  ) -> Option<ExtensionWaiter> {
    let host = execution_host();
    match mode {
      | ExtensionRegistrationMode::ClassicDeadline => {
        host.new_wait_signal().map(|signal| ExtensionWaiter::Bounded { signal, timeout: self.creation_timeout })
      },
      | ExtensionRegistrationMode::UntilCompletion => {
        if caller.may_wait_for_typed_owner(owner) {
          host.new_completion_signal().map(ExtensionWaiter::UntilCompletion)
        } else {
          None
        }
      },
    }
  }

  fn wait_for_entry(
    &self,
    key: &ExtensionKey,
    pending: &PendingExtension,
    waiter: Option<ExtensionWaiter>,
  ) -> Result<Option<ExtensionEntry>, ExtensionError> {
    if let Some(waiter) = waiter {
      let waiter = Arc::new(waiter);
      if pending.subscribe(&waiter) {
        waiter.wait()?;
      }
    }
    Ok(self.get(key))
  }
}

impl dyn ExtensionRegistry {
  /// Creates the extension of `id` with `create`, or returns the entry an
  /// earlier request left.
  ///
  /// Publishes failures before waking the waiters. Classic has a creation
  /// deadline; typed awaits the result of the other execution context.
  pub(crate) fn register_with<E: ExtensionId>(
    &self,
    id: &E,
    context: Option<usize>,
    mode: ExtensionRegistrationMode,
    create: impl FnOnce() -> Result<E::Ext, ExtensionError>,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    let key = ExtensionKey::of(id);
    let caller = ExtensionCaller::Weak(context);
    if let Some(entry) = self.reserve_or_wait(&key, caller, mode, id.fail_on_creation_access())? {
      return Self::result::<E>(entry);
    }
    let mut reservation = ExtensionReservation::new(self, &key);
    let result = self.record::<E>(&key, create());
    reservation.finish();
    result
  }

  /// Creates the extension of `id` with `create`, returns the entry an
  /// earlier request left, or attaches `on_complete` without blocking when
  /// another caller is currently creating it.
  pub(crate) fn register_then<E: ExtensionId, S: Send + 'static>(
    &self,
    id: &E,
    context: Option<usize>,
    state: S,
    create: impl FnOnce() -> Result<E::Ext, ExtensionError>,
    on_complete: impl FnOnce(S, Result<Arc<E::Ext>, ExtensionError>) + Send + 'static,
  ) -> ImmediateExtension<E, S> {
    let key = ExtensionKey::of(id);
    let caller = ExtensionCaller::Weak(context);
    match self.reserve(&key, caller, id.fail_on_creation_access()) {
      | Some(ExtensionEntry::Creating { pending, .. }) if !caller.reenters(pending.owner()) => {
        let callback: Box<dyn FnOnce(ExtensionEntry) + Send> =
          Box::new(move |entry| on_complete(state, Self::result::<E>(entry)));
        if let Some(callback) = pending.subscribe_callback(callback) {
          let entry = self.get(&key).unwrap_or_else(|| ExtensionEntry::Failed(ExtensionError::not_registered()));
          ignore_unwind(move || callback(entry));
        }
        None
      },
      | Some(entry) => Some((state, Self::result::<E>(entry))),
      | None => {
        let mut reservation = ExtensionReservation::new(self, &key);
        let result = self.record::<E>(&key, create());
        reservation.finish();
        Some((state, result))
      },
    }
  }

  pub(super) fn lookup_waiting<E: ExtensionId>(
    &self,
    id: &E,
    caller: ExtensionCaller,
    mode: ExtensionRegistrationMode,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    self
      .lookup_or_wait(&ExtensionKey::of(id), caller, mode, true)?
      .map_or_else(|| Err(ExtensionError::not_registered()), Self::result::<E>)
  }

  pub(super) fn try_get_or_publish_coordinated_shutdown(
    &self,
    create: impl FnOnce() -> CoordinatedShutdown,
  ) -> Result<Arc<CoordinatedShutdown>, ExtensionError> {
    // Each candidate initializes only its own tasks. Publishing a ready
    // coordinator lets terminate race with registration without bypassing
    // coordinated shutdown or waiting for another caller.
    let key = ExtensionKey::of(&CoordinatedShutdownId);
    match self.get(&key) {
      | Some(ExtensionEntry::Created(extension)) => {
        Ok(extension.downcast::<CoordinatedShutdown>().expect("the registry stores the type the id created"))
      },
      | Some(ExtensionEntry::Failed(error)) => Err(error),
      | Some(ExtensionEntry::Creating { .. }) | None => self.record::<CoordinatedShutdownId>(&key, Ok(create())),
    }
  }

  pub(super) fn get_or_publish_coordinated_shutdown(
    &self,
    create: impl FnOnce() -> CoordinatedShutdown,
  ) -> Option<Arc<CoordinatedShutdown>> {
    self.try_get_or_publish_coordinated_shutdown(create).ok()
  }

  fn record<E: ExtensionId>(
    &self,
    key: &ExtensionKey,
    result: Result<E::Ext, ExtensionError>,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    let entry = match result {
      | Ok(extension) => ExtensionEntry::Created(Arc::from(Box::new(extension) as Box<dyn Any + Send + Sync>)),
      | Err(error) => ExtensionEntry::Failed(error),
    };
    Self::result::<E>(self.publish(key, entry))
  }

  fn result<E: ExtensionId>(entry: ExtensionEntry) -> Result<Arc<E::Ext>, ExtensionError> {
    match entry {
      | ExtensionEntry::Created(extension) => {
        Ok(extension.downcast::<E::Ext>().expect("the registry stores the type the id created"))
      },
      | ExtensionEntry::Failed(error) => Err(error),
      | ExtensionEntry::Creating { .. } => Err(ExtensionError::in_progress()),
    }
  }
}

impl ActorSystem {
  /// Creates a running actor system as [`new`](Self::new) does, and then
  /// creates the extensions `startup` lists, the library column first.
  ///
  /// Mirrors a Pekko system whose configuration lists extensions in
  /// `pekko.extensions` and `pekko.library-extensions`. The extensions
  /// libraries registered with
  /// [`library_extension!`](crate::library_extension) come before both
  /// columns, as the `reference.conf` entries of the libraries are part
  /// of `pekko.library-extensions`.
  ///
  /// # Errors
  ///
  /// A failure to create any of the extensions, or to read the link-time
  /// registrations, fails the system's creation: the half-started system
  /// is terminated and the failure is returned.
  ///
  /// Returns every failure that [`try_with_setup`](Self::try_with_setup)
  /// returns as well, such as a missing clock.
  pub fn with_extensions(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    startup: ExtensionStartup,
  ) -> Result<Self, ExtensionError> {
    Self::try_start(name, Some(boundary), ActorSystemSetup::empty(), None)
      .map_err(|error| ExtensionError::system_not_started(&error))?
      .try_with_library_extensions(|system| startup.run(system))
  }

  /// Creates the extension of `id` in this system, or returns the instance
  /// an earlier registration created.
  ///
  /// Mirrors `ExtensionId.apply` and `ActorSystem.registerExtension`: the
  /// first request for an id creates the extension, and every later
  /// request returns that same instance. A creation failure is kept and
  /// returned to later requests instead of being retried, as Pekko keeps
  /// the `Throwable` a creation raised. A request from another execution
  /// context that arrives while the extension is being created waits up to
  /// the system's creation timeout for the result or kept failure (returning
  /// an in-progress error on hosts without a wait signal). Same-context
  /// re-entry returns an in-progress error immediately without waiting, or
  /// keeps the re-entry failure supplied by the id. If a classic creation
  /// panics, the panic propagates, waiters are woken, and waiters and later
  /// requests return the kept creation failure, as Pekko keeps the
  /// `Throwable`.
  ///
  /// # Errors
  ///
  /// Returns the [`ExtensionError`] of the creation, whether this call or an
  /// earlier one ran it. Returns an error as well on same-context re-entry, on
  /// overlapping creation when the host has no wait signal, when the wait for
  /// another context's creation exceeds the creation timeout, and when the
  /// system's extensions are gone.
  pub fn register_extension<E: ExtensionId>(&mut self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let extensions = self.extensions.registry().ok_or_else(ExtensionError::not_registered)?;
    let key = ExtensionKey::of(id);
    let caller = extensions.classic_caller(&self.executor);
    if let Some(entry) = extensions.reserve_or_wait(
      &key,
      caller,
      ExtensionRegistrationMode::ClassicDeadline,
      id.fail_on_creation_access(),
    )? {
      return <dyn ExtensionRegistry>::result::<E>(entry);
    }
    let mut reservation = ExtensionReservation::new(&*extensions, &key);
    let result = extensions.record::<E>(&key, id.create_extension(self));
    reservation.finish();
    result
  }

  /// Returns the extension of `id` when it has been created in this
  /// system, without creating it.
  ///
  /// Mirrors `ActorSystem.extension`, which only looks up: an id that was
  /// never registered fails, a creation that failed returns its kept
  /// failure, and a request from another execution context while creation
  /// is in progress waits up to the system's creation timeout (returning an
  /// in-progress error on hosts without a wait signal). Same-context
  /// re-entry returns an in-progress error immediately, or keeps the
  /// re-entry failure supplied by the id.
  ///
  /// # Errors
  ///
  /// Returns an [`ExtensionError`] when `id` was never registered or the
  /// system's extensions are gone, and the kept failure when the creation
  /// failed. Returns an error as well on same-context re-entry, on overlapping
  /// creation when the host has no wait signal, and when the wait for another
  /// context's creation exceeds the creation timeout.
  pub fn extension<E: ExtensionId>(&self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let extensions = self.extensions.registry().ok_or_else(ExtensionError::not_registered)?;
    let caller = extensions.classic_caller(&self.executor);
    extensions.lookup_waiting(id, caller, ExtensionRegistrationMode::ClassicDeadline)
  }

  pub(crate) fn extension_creation_failure<E: ExtensionId>(&self, id: &E) -> Option<ExtensionError> {
    match self.extensions.registry()?.get(&ExtensionKey::of(id))? {
      | ExtensionEntry::Failed(error) => Some(error),
      | _ => None,
    }
  }

  /// Returns whether the extension of `id` has been created successfully
  /// in this system.
  ///
  /// Mirrors `ActorSystem.hasExtension` within the promise of its
  /// documentation: a request from another execution context while creation
  /// is in progress waits up to the system's creation timeout before
  /// reporting whether creation succeeded. An id whose creation failed or
  /// timed out answers `false` here, where Pekko's `hasExtension` rethrows
  /// the kept failure. Use [`extension`](Self::extension) to see the failure
  /// itself.
  pub fn has_extension<E: ExtensionId>(&self, id: &E) -> bool {
    let Some(extensions) = self.extensions.registry() else {
      return false;
    };
    let caller = extensions.classic_caller(&self.executor);
    let mode = ExtensionRegistrationMode::ClassicDeadline;
    let entry = extensions.lookup_or_wait(&ExtensionKey::of(id), caller, mode, false);
    matches!(entry, Ok(Some(ExtensionEntry::Created(_))))
  }

  pub(super) fn coordinated_shutdown(&self) -> Option<Arc<CoordinatedShutdown>> {
    self.try_coordinated_shutdown().ok()
  }

  pub(crate) fn try_coordinated_shutdown(&self) -> Result<Arc<CoordinatedShutdown>, ExtensionError> {
    self
      .extensions
      .registry()
      .ok_or_else(ExtensionError::system_gone)?
      .try_get_or_publish_coordinated_shutdown(|| CoordinatedShutdownId::create(self))
  }

  /// Gets or installs the typed adapter for this system.
  ///
  /// Mirrors `AdapterExtension(system).adapter`: the first caller creates the
  /// adapter, and everyone else gets that one. The typed crate supplies
  /// `create` to assemble the adapter from existing handles. It must only wrap
  /// those handles: driving the executor may run callbacks that re-enter this
  /// conversion while initialization is pending.
  ///
  /// # Errors
  ///
  /// Another context that comes while `create` runs waits up to the system's
  /// creation timeout, and gets an error after it. It gets an in-progress error
  /// at once when its execution host has no wait signal. So does a call that
  /// `create` itself makes. If `create` panics, the panic propagates, and
  /// waiters and later callers get the kept failure, as Pekko keeps the
  /// `Throwable`. A view that `create` got and that outlives the system gets an
  /// `ActorSystemGone` error.
  ///
  /// # Panics
  ///
  /// Panics if the caller uses a different adapter type for the same system.
  #[doc(hidden)]
  pub fn cached_adapter<A: Any + Send + Sync>(&self, create: impl FnOnce(Self) -> A) -> Result<Arc<A>, ExtensionError> {
    let key = ExtensionKey::of_type::<AdapterKey>();
    let ExtensionAccess::Adapter { extensions, instance } = &self.extensions else {
      return self.downgrade().cached_adapter(create);
    };
    let instance = instance.downcast_ref::<Weak<A>>().expect("the system already has an adapter of another type");
    if let Some(adapter) = instance.upgrade() {
      return Ok(adapter);
    }
    // `create` is still running, or it panicked, or the system is gone.
    // The entry tells which.
    let entry = extensions.upgrade().and_then(|extensions| extensions.get(&key));
    entry.map_or_else(|| Err(ExtensionError::system_gone()), Self::adapter_of)
  }

  fn adapter_of<A: Any + Send + Sync>(entry: ExtensionEntry) -> Result<Arc<A>, ExtensionError> {
    match entry {
      | ExtensionEntry::Created(adapter) => {
        Ok(Arc::clone(adapter.downcast_ref::<Arc<A>>().expect("the system already has an adapter of another type")))
      },
      | ExtensionEntry::Failed(error) => Err(error),
      | ExtensionEntry::Creating { .. } => Err(ExtensionError::in_progress()),
    }
  }
}

impl WeakActorSystem {
  /// Gets or installs the typed adapter for this system, as
  /// [`ActorSystem::cached_adapter`] does, from a handle an actor holds.
  ///
  /// Mirrors `ActorSystemAdapter(classicActorContext.system)`
  /// (`ActorContextAdapter.scala:65`, `ActorSystemAdapter.scala:145-159`).
  /// The system keeps the adapter, and this handle keeps nothing.
  ///
  /// # Errors
  ///
  /// Fails as [`ActorSystem::cached_adapter`] does, and with an
  /// `ActorSystemGone` error once the system has been dropped.
  ///
  /// # Panics
  ///
  /// Panics if the caller uses a different adapter type for the same system.
  #[doc(hidden)]
  pub fn cached_adapter<A: Any + Send + Sync>(
    &self,
    create: impl FnOnce(ActorSystem) -> A,
  ) -> Result<Arc<A>, ExtensionError> {
    let executor = self.executor.upgrade().ok_or_else(ExtensionError::system_gone)?;
    let extensions = executor.extension_registry().ok_or_else(ExtensionError::system_gone)?;
    let key = ExtensionKey::of_type::<AdapterKey>();
    // Several contexts may share the system here, so a caller without a name
    // must not count as the one that creates the adapter.
    let caller = ExtensionCaller::Weak(executor.effective_context_id());
    let entry = match extensions.reserve_or_wait(&key, caller, ExtensionRegistrationMode::ClassicDeadline, None)? {
      | Some(entry) => entry,
      | None => {
        let mut reservation = ExtensionReservation::new(&*extensions, &key);
        let adapter = Arc::new_cyclic(|this| {
          let access =
            ExtensionAccess::Adapter { extensions: Arc::downgrade(&extensions), instance: Box::new(this.clone()) };
          create(self.adapter_view(&executor, extensions.setup(), access))
        });
        let created = ExtensionEntry::Created(Arc::from(Box::new(adapter) as Box<dyn Any + Send + Sync>));
        let entry = extensions.publish(&key, created);
        reservation.finish();
        entry
      },
    };
    ActorSystem::adapter_of(entry)
  }
}
