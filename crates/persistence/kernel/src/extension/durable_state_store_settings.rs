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

//! The settings of one durable state store plugin.

use alloc::boxed::Box;
use core::{any::type_name, fmt};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, extension::ExtensionError},
  drop_one_by_one::DropOneByOne,
  sync::Arc,
};
use fraktor_persistence_port::registry::ErasedDurableStateStore;

type StoreFactory =
  dyn Fn(&WeakActorSystem, &str) -> Result<Box<dyn ErasedDurableStateStore>, ExtensionError> + Send + Sync;

/// What the configuration of a durable state store holds below the path of the plugin.
///
/// A Rust program has no class loader, so a factory stands where the configuration of Pekko names the
/// class of the `DurableStateStoreProvider` (`PersistencePlugin.scala:79-114`).
#[derive(Clone)]
pub struct DurableStateStoreSettings {
  /// Always there. The drop of what the factory of the user captured may panic.
  create: DropOneByOne<Option<Arc<StoreFactory>>>,
  factory_name: &'static str,
}

impl DurableStateStoreSettings {
  /// Creates the settings of the store that `create` makes from the actor system and the path that the
  /// settings are stored under.
  ///
  /// The [`DurableStateStoreRegistry`](super::DurableStateStoreRegistry) calls `create` once in a
  /// system. To share a store with others, return a clone of its handle.
  pub fn new<S, F>(create: F) -> Self
  where
    S: ErasedDurableStateStore,
    F: Fn(&WeakActorSystem, &str) -> Result<S, ExtensionError> + Send + Sync + 'static,
  {
    let erased = move |system: &WeakActorSystem, path: &str| {
      create(system, path).map(|store| Box::new(store) as Box<dyn ErasedDurableStateStore>)
    };
    let create = Arc::from(Box::new(erased) as Box<StoreFactory>);
    Self { create: DropOneByOne(Some(create)), factory_name: type_name::<F>() }
  }

  pub(super) const fn factory_name(&self) -> &'static str {
    self.factory_name
  }

  pub(super) fn create(
    &self,
    system: &WeakActorSystem,
    config_path: &str,
  ) -> Result<Box<dyn ErasedDurableStateStore>, ExtensionError> {
    let create = self.create.as_ref().expect("nobody takes the factory out");
    create(system, config_path)
  }
}

impl fmt::Debug for DurableStateStoreSettings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("DurableStateStoreSettings").field("factory", &self.factory_name).finish()
  }
}
