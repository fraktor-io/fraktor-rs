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

//! The id under which the registry of the classic system keeps a typed extension.

use alloc::{format, string::String};
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId as ClassicExtensionId},
};

use crate::extension::{ExtensionId, ExtensionKey, TypedExtension};

/// Stands for the typed id `E` in the registry of the classic system.
///
/// `ExtensionsImpl` keeps the typed extensions in a map of its own
/// (`ExtensionsImpl.scala:37`). A type of its own for each typed id keeps them
/// apart from the classic ones here, so that a Rust type which is both a typed
/// and a classic id names two extensions.
pub(crate) struct TypedExtensionId<E> {
  name: String,
  _id: PhantomData<fn() -> E>,
}

impl<E: ExtensionId> TypedExtensionId<E> {
  /// Returns the classic id of `id`, which tells the keys of ids of the type
  /// `E` apart.
  pub(crate) fn of(id: &E) -> Self {
    let key = id.key();
    let name = if key == ExtensionKey::of_type::<E>() { String::new() } else { format!("{key:?}") };
    Self { name, _id: PhantomData }
  }
}

impl<E: ExtensionId> ClassicExtensionId for TypedExtensionId<E> {
  type Ext = TypedExtension<E::Ext>;

  fn create_extension(&self, _: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    Err(ExtensionError::new("UnsupportedOperationException", "a typed system creates its extensions"))
  }

  fn instance_name(&self) -> &str {
    &self.name
  }
}
