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

//! The event adapters of one journal, found by the type of an event.

use alloc::{collections::BTreeMap, format, string::String, string::ToString, vec::Vec};
use core::{
  any::{Any, TypeId},
  cell::RefCell,
  fmt,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    extension::ExtensionError,
    logging::{LogClass, LogLevel, LogPublisher},
  },
  drop_one_by_one::DropOneByOne,
  message::Message,
  serialization::{SerializableType, SerializableTypes, Serialization, SerializationExtension},
  sync::{Arc, LendCell},
};

use super::{EventAdapter, EventAdapterSettings, EventAdaptersError};

/// The name that binds an adapter to every event, as the root class of the JVM
/// does in Pekko.
const ROOT_TYPE: &str = "java.lang.Object";

/// The adapters that the settings of one journal bind to event types.
///
/// Mirrors `EventAdapters` (`EventAdapters.scala`). Pekko finds the adapter
/// through the class of the event. Here the serialization setup of the system
/// declares the names of the event types and which type is a subtype of which.
pub struct EventAdapters {
  serialization: Arc<Serialization>,
  /// Subtypes come before their supertypes.
  bindings: DropOneByOne<Vec<(BoundType, EventAdapter)>>,
  found: LendCell<RefCell<Found>>,
  log: Option<LogPublisher>,
}

/// The event type that a binding names.
enum BoundType {
  Root,
  Registered(SerializableType),
}

/// The adapter of every type that was looked up.
#[derive(Default)]
struct Found {
  registered: DropOneByOne<BTreeMap<String, EventAdapter>>,
  unregistered: DropOneByOne<BTreeMap<TypeId, EventAdapter>>,
}

impl EventAdapters {
  /// Creates every adapter of `settings` and orders the bindings from the most
  /// specific type to the least specific one.
  ///
  /// # Errors
  ///
  /// Fails when a binding names an adapter that `settings` does not define or a
  /// type that the system does not know, when an adapter cannot be created, and
  /// when the system has no serialization extension.
  ///
  /// # Panics
  ///
  /// Panics when the system is gone.
  pub fn new(system: &WeakActorSystem, settings: &EventAdapterSettings) -> Result<Self, EventAdaptersError> {
    settings.check()?;
    let serialization = system.extension(&SerializationExtension)?;
    let mut adapters = DropOneByOne(BTreeMap::new());
    for (name, create) in settings.adapters.iter() {
      adapters.insert(name.as_str(), create(system)?);
    }
    let mut bindings = DropOneByOne(Vec::new());
    let mut found = Found::default();
    for (type_name, bound) in &settings.bindings {
      let ty = BoundType::named(type_name, serialization.types())?;
      let adapter = match bound.as_slice() {
        | [only] => adapters[only.as_str()].clone(),
        | several => EventAdapter::combined_read(several.iter().map(|name| &adapters[name.as_str()])),
      };
      found.registered.insert(type_name.clone(), adapter.clone());
      insert_sorted(&mut bindings, ty, adapter, serialization.types());
    }
    Ok(Self { serialization, bindings, found: LendCell::new(RefCell::new(found)), log: publisher(system) })
  }

  /// Returns the adapter of the most specific type that `event_type` is or is a
  /// subtype of, or [`EventAdapter::identity`] when none is bound.
  pub fn get(&self, event_type: &SerializableType) -> EventAdapter {
    let name = event_type.name();
    if let Some(adapter) = self.with_found(|found| found.registered.get(name).cloned()) {
      return adapter;
    }
    let adapter = self.most_specific(|bound| bound.is_assignable_from(event_type, self.serialization.types()));
    let raced = self.with_found(|found| found.registered.insert(name.to_string(), adapter.clone()));
    self.log_first(raced.is_none(), &adapter, name);
    adapter
  }

  /// Returns the adapter of the type of `event`, as [`get`](Self::get) does. An
  /// event whose type has no name is only covered by a binding for every event.
  pub fn for_event(&self, event: &Message) -> EventAdapter {
    if let Some(event_type) = self.serialization.types().for_message(event) {
      return self.get(event_type);
    }
    let type_id = event.inspect_payload(Any::type_id);
    if let Some(adapter) = self.with_found(|found| found.unregistered.get(&type_id).cloned()) {
      return adapter;
    }
    let adapter = self.most_specific(|bound| matches!(bound, BoundType::Root));
    let raced = self.with_found(|found| found.unregistered.insert(type_id, adapter.clone()));
    self.log_first(raced.is_none(), &adapter, event.payload_type_name());
    adapter
  }

  fn most_specific(&self, covers: impl Fn(&BoundType) -> bool) -> EventAdapter {
    let binding = self.bindings.iter().find(|(bound, _)| covers(bound));
    binding.map_or_else(EventAdapter::identity, |(_, adapter)| adapter.clone())
  }

  fn with_found<R>(&self, access: impl FnOnce(&mut Found) -> R) -> R {
    let found = self.found.lend().expect("nobody takes the table out");
    let mut found = found.borrow_mut();
    access(&mut found)
  }

  fn log_first(&self, first: bool, adapter: &EventAdapter, type_name: &str) {
    if let Some(log) = self.log.as_ref().filter(|log| first && log.is_debug_enabled()) {
      log.log(LogLevel::Debug, "Using EventAdapter: {} for event [{}]", &[&format!("{adapter:?}") as &str, type_name]);
    }
  }
}

impl fmt::Debug for EventAdapters {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_map().entries(self.bindings.iter().map(|(bound, adapter)| (bound.name(), adapter))).finish()
  }
}

impl BoundType {
  fn named(name: &str, types: &SerializableTypes) -> Result<Self, ExtensionError> {
    if name == ROOT_TYPE {
      return Ok(Self::Root);
    }
    let ty = types.by_name(name).cloned();
    ty.map(Self::Registered).ok_or_else(|| ExtensionError::new("ClassNotFoundException", name))
  }

  fn name(&self) -> &str {
    match self {
      | Self::Root => ROOT_TYPE,
      | Self::Registered(ty) => ty.name(),
    }
  }

  fn is_assignable_from(&self, ty: &SerializableType, types: &SerializableTypes) -> bool {
    match self {
      | Self::Root => true,
      | Self::Registered(bound) => types.is_assignable_from(bound, ty),
    }
  }
}

/// Puts the binding before the first one that covers its type, or at the end.
fn insert_sorted(
  bindings: &mut Vec<(BoundType, EventAdapter)>,
  ty: BoundType,
  adapter: EventAdapter,
  types: &SerializableTypes,
) {
  let covering = match &ty {
    | BoundType::Root => None,
    | BoundType::Registered(ty) => bindings.iter().position(|(bound, _)| bound.is_assignable_from(ty, types)),
  };
  bindings.insert(covering.unwrap_or(bindings.len()), (ty, adapter));
}

fn publisher(system: &WeakActorSystem) -> Option<LogPublisher> {
  let dead_letters = system.dead_letters();
  let address = dead_letters.path().root().address().clone();
  let source = format!("EventAdapters({}://{})", address.protocol(), address.system());
  system.event_stream().map(|stream| LogPublisher::new(&stream, &source, LogClass::new(0)))
}
