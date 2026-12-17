// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Per-system registry for typed extensions.

use alloc::{
  collections::{btree_map::Entry, BTreeMap},
  sync::{Arc, Weak},
  vec::Vec,
};
use core::{any::Any, convert::Infallible, mem};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::{ActorSystem as ClassicActorSystem, WeakActorSystem},
  extension::{Extension as ClassicExtension, ExtensionError, ExtensionId as ClassicExtensionId},
};
use fraktor_actor_kernel_domain::extension::ExtensionCaller;
use fraktor_actor_port::{execution_host, CompletionSignal};
use spin::Mutex;

use crate::{
  actor_system::ActorSystem,
  extension::{ExtensionId, ExtensionKey, ExtensionSetup},
};

#[derive(Default)]
struct PendingTypedExtension(Mutex<(bool, Vec<Arc<dyn CompletionSignal>>)>);

impl PendingTypedExtension {
  fn wait(&self) -> bool {
    let Some(signal) = execution_host().new_completion_signal() else { return false };
    let signal: Arc<dyn CompletionSignal> = Arc::from(signal);
    let wait = {
      let mut state = self.0.lock();
      if state.0 {
        false
      } else {
        state.1.push(Arc::clone(&signal));
        true
      }
    };
    if wait {
      signal.wait();
    }
    true
  }

  fn complete(&self) {
    let (_prev, waiters) = {
      let mut s = self.0.lock();
      (mem::replace(&mut s.0, true), mem::take(&mut s.1))
    };
    waiters.into_iter().for_each(|w| w.notify());
  }
}

#[derive(Clone)]
enum TypedExtensionEntry {
  Creating { owner: ExtensionCaller, pending: Arc<PendingTypedExtension> },
  Created(Arc<dyn Any + Send + Sync>),
  Failed(ExtensionError),
}

struct ReservationGuard<'a> {
  registry: &'a TypedExtensionRegistry,
  key: ExtensionKey,
  pending: Arc<PendingTypedExtension>,
  finished: bool,
}

impl Drop for ReservationGuard<'_> {
  fn drop(&mut self) {
    if !self.finished {
      let err = ExtensionError::new("ExtensionCreationPanicked", "extension factory panicked");
      self.registry.publish(self.key, TypedExtensionEntry::Failed(err), &self.pending);
    }
  }
}

struct TypedExtensionRegistryId;
impl ClassicExtensionId for TypedExtensionRegistryId {
  type Ext = TypedExtensionRegistry;
  fn create_extension(&self, _: &mut ClassicActorSystem) -> Result<Self::Ext, ExtensionError> {
    Ok(TypedExtensionRegistry::default())
  }
}

/// Shared typed extension registry attached to the underlying classic system.
#[derive(Default)]
pub(crate) struct TypedExtensionRegistry {
  entries: Mutex<BTreeMap<ExtensionKey, TypedExtensionEntry>>,
  typed_system: Mutex<Option<Weak<ActorSystem<Infallible>>>>,
}

impl ClassicExtension for TypedExtensionRegistry {}

impl TypedExtensionRegistry {
  pub(crate) fn try_for_weak(system: &WeakActorSystem) -> Result<Arc<Self>, ExtensionError> {
    system.register_typed_extension_with(&TypedExtensionRegistryId, |_| Ok(Self::default()))
  }

  pub(crate) fn bind_typed_system(&self, system: &Arc<ActorSystem<Infallible>>) {
    drop(self.typed_system.lock().replace(Arc::downgrade(system)));
  }

  pub(crate) fn typed_system(&self) -> Option<Arc<ActorSystem<Infallible>>> {
    self.typed_system.lock().clone()?.upgrade()
  }

  pub(crate) fn register_extension<E: ExtensionId>(
    &self,
    id: &E,
    sys: &ActorSystem<Infallible>,
  ) -> Result<Arc<E::Ext>, ExtensionError> {
    let (key, caller) = (id.key(), ExtensionCaller::Weak(execution_host().context_id()));
    let reserved = match self.entries.lock().entry(key) {
      | Entry::Occupied(e) => match e.get() {
        | TypedExtensionEntry::Creating { owner, pending } if caller.may_wait_for_typed_owner(*owner) => {
          Err(Some(Arc::clone(pending)))
        },
        | existing => return Self::resolve::<E>(existing.clone()),
      },
      | Entry::Vacant(slot) => {
        let pending = Arc::new(PendingTypedExtension::default());
        slot.insert(TypedExtensionEntry::Creating { owner: caller, pending: Arc::clone(&pending) });
        Ok(pending)
      },
    };
    let pending = match reserved {
      | Ok(pending) => pending,
      | Err(Some(pending)) if pending.wait() => {
        return self.entries.lock().get(&key).cloned().map_or_else(Self::not_registered, Self::resolve::<E>);
      },
      | Err(_) => return Err(ExtensionError::new("ExtensionInProgress", "extension is being created")),
    };
    let mut guard = ReservationGuard { registry: self, key, pending, finished: false };
    let created = match sys.settings().setup().get::<ExtensionSetup<E>>() {
      | Some(ov) if ov.ext_id_key() == key => ov.create_extension(sys),
      | _ => id.create_extension(sys),
    };
    let (entry, outcome) = match created {
      | Ok(ext) => {
        let arc = Arc::new(ext);
        let erased: Arc<dyn Any + Send + Sync> = Arc::clone(&arc) as Arc<E::Ext>;
        (TypedExtensionEntry::Created(erased), Ok(arc))
      },
      | Err(err) => (TypedExtensionEntry::Failed(err.clone()), Err(err)),
    };
    guard.finished = true;
    self.publish(key, entry, &guard.pending);
    outcome
  }

  pub(crate) fn extension<E: ExtensionId>(&self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    self.lookup_or_wait(id.key())?.map_or_else(Self::not_registered, Self::resolve::<E>)
  }

  pub(crate) fn has_extension<E: ExtensionId>(&self, id: &E) -> bool {
    matches!(self.lookup_or_wait(id.key()), Ok(Some(TypedExtensionEntry::Created(_))))
  }

  fn lookup_or_wait(&self, key: ExtensionKey) -> Result<Option<TypedExtensionEntry>, ExtensionError> {
    let caller = ExtensionCaller::Weak(execution_host().context_id());
    match self.entries.lock().get(&key).cloned() {
      | Some(TypedExtensionEntry::Creating { owner, pending }) => {
        if !caller.may_wait_for_typed_owner(owner) || !pending.wait() {
          return Err(ExtensionError::new("ExtensionInProgress", "extension is being created"));
        }
        Ok(self.entries.lock().get(&key).cloned())
      },
      | other => Ok(other),
    }
  }

  fn publish(&self, key: ExtensionKey, entry: TypedExtensionEntry, pending: &PendingTypedExtension) {
    drop(self.entries.lock().insert(key, entry));
    pending.complete();
  }

  fn not_registered<T>() -> Result<T, ExtensionError> {
    Err(ExtensionError::new("ExtensionNotRegistered", "extension is not registered"))
  }

  fn resolve<E: ExtensionId>(entry: TypedExtensionEntry) -> Result<Arc<E::Ext>, ExtensionError> {
    match entry {
      | TypedExtensionEntry::Created(erased) => Ok(erased.downcast::<E::Ext>().expect("typed extension type matches")),
      | TypedExtensionEntry::Failed(error) => Err(error),
      | TypedExtensionEntry::Creating { .. } => {
        Err(ExtensionError::new("ExtensionInProgress", "extension is being created"))
      },
    }
  }
}
