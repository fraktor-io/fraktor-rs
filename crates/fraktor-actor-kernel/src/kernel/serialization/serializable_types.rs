// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The names available to serializer factories and bindings.

use alloc::collections::BTreeMap;
use core::any::{Any, TypeId};

use crate::kernel::sync::Arc;

use super::SerializableType;

/// The two-way lookup of registered concrete message types.
///
/// A Rust type can have multiple names. Its first name is canonical when a
/// manifest needs to be written.
#[derive(Clone, Default)]
pub struct SerializableTypes {
  named: BTreeMap<Arc<str>, SerializableType>,
  primary_names: BTreeMap<TypeId, Arc<str>>,
}

impl SerializableTypes {
  /// Registers a concrete type under the given serialization name.
  ///
  /// Returns the type descriptor used by programmatic bindings.
  ///
  /// # Panics
  ///
  /// Panics if the name has already been registered for another Rust type.
  pub fn register<T: Any>(&mut self, name: &str) -> SerializableType {
    let type_id = TypeId::of::<T>();
    if let Some(existing) = self.named.get(name) {
      assert_eq!(existing.type_id, type_id, "serialization name [{name}] belongs to another type");
      return existing.clone();
    }
    let name = Arc::<str>::from(name);
    let ty = SerializableType { type_id, name: Arc::clone(&name) };
    self.primary_names.entry(type_id).or_insert_with(|| Arc::clone(&name));
    self.named.insert(name, ty.clone());
    ty
  }

  /// Returns the canonical descriptor for a concrete Rust type.
  pub fn by_type_id(&self, type_id: TypeId) -> Option<&SerializableType> {
    self.primary_names.get(&type_id).and_then(|name| self.named.get(name))
  }

  /// Returns the descriptor for a registered name, including aliases.
  pub fn by_name(&self, name: &str) -> Option<&SerializableType> {
    self.named.get(name)
  }
}
