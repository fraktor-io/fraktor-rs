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

//! The event adapters that the settings of one journal plugin name.

use alloc::{
  boxed::Box,
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};
use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, extension::ExtensionError},
  drop_one_by_one::DropOneByOne,
  sync::Arc,
};

use super::{EventAdapter, EventAdaptersError};

type EventAdapterFactory = dyn Fn(&WeakActorSystem) -> Result<EventAdapter, ExtensionError> + Send + Sync;

/// What `event-adapters` and `event-adapter-bindings` hold in the
/// configuration of a journal plugin.
///
/// A Rust program has no class loader, so a factory stands where the
/// configuration of Pekko names the class of an adapter.
#[derive(Clone, Default)]
pub struct EventAdapterSettings {
  /// The drop of what a factory of the user captured may panic.
  pub(super) adapters: DropOneByOne<BTreeMap<String, Arc<EventAdapterFactory>>>,
  pub(super) bindings: Vec<(String, Vec<String>)>,
}

impl EventAdapterSettings {
  /// Creates settings without adapters. Such a journal adapts nothing.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Calls the adapter that `create` returns `name`, in place of an earlier
  /// one of that name.
  ///
  /// `create` gets the system, as the constructor of a Pekko adapter may ask
  /// for the `ExtendedActorSystem`. The handle does not keep the system alive,
  /// so the adapter may keep it.
  #[must_use]
  pub fn with_adapter(
    mut self,
    name: &str,
    create: impl Fn(&WeakActorSystem) -> Result<EventAdapter, ExtensionError> + Send + Sync + 'static,
  ) -> Self {
    let create = Arc::from(Box::new(create) as Box<EventAdapterFactory>);
    drop(DropOneByOne(self.adapters.insert(name.to_string(), create)));
    self
  }

  /// Binds the adapters called `adapters` to the event type `type_name` and
  /// its subtypes, in place of an earlier binding of that type.
  ///
  /// `type_name` is a name that the serialization setup of the system
  /// registers, or `java.lang.Object` for every event. More than one adapter
  /// for a type only read: each gets the stored event, and what they return
  /// follows one after the other.
  #[must_use]
  pub fn with_binding<'a>(mut self, type_name: &str, adapters: impl IntoIterator<Item = &'a str>) -> Self {
    let adapters = adapters.into_iter().map(ToString::to_string).collect();
    match self.bindings.iter_mut().find(|(bound, _)| bound == type_name) {
      | Some((_, bound)) => *bound = adapters,
      | None => self.bindings.push((type_name.to_string(), adapters)),
    }
    self
  }

  /// Fails when a binding names an adapter that is not defined.
  pub(super) fn check(&self) -> Result<(), EventAdaptersError> {
    for (type_name, bound) in &self.bindings {
      if let Some(undefined) = bound.iter().find(|name| !self.adapters.contains_key(*name)) {
        return Err(EventAdaptersError::UndefinedAdapter {
          type_name: type_name.clone(),
          adapter: undefined.clone(),
          bindings: bound.clone(),
          known_adapters: self.adapters.keys().cloned().collect(),
        });
      }
    }
    Ok(())
  }
}

impl fmt::Debug for EventAdapterSettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("EventAdapterSettings")
      .field("adapters", &self.adapters.keys())
      .field("bindings", &self.bindings)
      .finish()
  }
}
