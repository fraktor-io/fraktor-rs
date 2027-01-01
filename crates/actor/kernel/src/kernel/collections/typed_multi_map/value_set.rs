// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The values of one key of a typed multi-map.

use alloc::{boxed::Box, vec::Vec};
use core::{
  any::Any,
  fmt,
  hash::{Hash, Hasher},
};

use fraktor_actor_domain::collections::MappingRemoval;

use super::erased_value::ErasedValue;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;
use crate::kernel::user_value::UserValue;

/// An immutable set of values, which can have several types. Clones share the
/// values.
#[derive(Clone, Default)]
pub(super) struct ValueSet(Arc<DropOneByOne<Vec<Arc<dyn ErasedValue>>>>);

impl ValueSet {
  pub(super) fn values<V: Any>(&self) -> impl Iterator<Item = &V> {
    self.0.iter().map(|held| {
      let held: &dyn Any = &**held;
      held.downcast_ref().expect("TypedMultiMap value does not match the key's value type")
    })
  }

  fn contains(&self, value: &dyn Any) -> bool {
    self.0.iter().any(|held| held.is_equal_to(value))
  }

  pub(super) fn inserted<V: ErasedValue>(self, value: V) -> Self {
    if self.contains(&value) {
      drop(UserValue::new(value));
      return self;
    }
    let mut values = DropOneByOne::clone(&self.0);
    values.push(Arc::from(Box::new(value) as Box<dyn ErasedValue>));
    Self(Arc::new(values))
  }

  /// Returns the entry after removal. `None` means the key is absent.
  pub(super) fn without_value(entry: Option<&Self>, value: &dyn Any) -> Option<Self> {
    let facts = entry.map(|set| (set.0.len(), set.contains(value)));
    match MappingRemoval::decide(facts) {
      | MappingRemoval::Unchanged => entry.cloned(),
      | MappingRemoval::RemoveKey => None,
      | MappingRemoval::RemoveValue => {
        let remaining = |set: &Self| set.0.iter().filter(|held| !held.is_equal_to(value)).cloned().collect();
        entry.map(|set| Self(Arc::new(DropOneByOne(remaining(set)))))
      },
    }
  }
}

impl PartialEq for ValueSet {
  /// Compares without regard to the order of the values.
  fn eq(&self, other: &Self) -> bool {
    self.0.len() == other.0.len()
      && self.0.iter().all(|held| {
        let held: &dyn Any = &**held;
        other.contains(held)
      })
  }
}

impl Eq for ValueSet {}

impl Hash for ValueSet {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.0.len().hash(state);
  }
}

impl fmt::Debug for ValueSet {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_set().entries(self.0.iter()).finish()
  }
}
