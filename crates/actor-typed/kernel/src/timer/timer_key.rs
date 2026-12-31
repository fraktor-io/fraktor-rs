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

//! Type-erased timer key for [`TimerScheduler`](crate::timer::TimerScheduler).

use alloc::{string::String, sync::Arc};
use core::{
  fmt,
  hash::{Hash, Hasher},
};

use crate::internal::timer::TimerKeyInner;

/// Identifies a timer registered in a [`TimerScheduler`](crate::timer::TimerScheduler).
///
/// Mirrors the `key: Any` parameter of Pekko's `TimerScheduler`. Two keys are
/// equal when they have the same concrete type and compare equal.
#[derive(Clone)]
pub struct TimerKey {
  inner: Arc<dyn TimerKeyInner>,
}

impl TimerKey {
  /// Wraps `key` as a type-erased [`TimerKey`].
  pub fn new<K: Eq + Hash + fmt::Debug + Send + Sync + 'static>(key: K) -> Self {
    Self { inner: Arc::new(key) }
  }
}

impl From<&str> for TimerKey {
  fn from(value: &str) -> Self {
    Self::new(String::from(value))
  }
}

impl From<String> for TimerKey {
  fn from(value: String) -> Self {
    Self::new(value)
  }
}

impl PartialEq for TimerKey {
  /// Compares as `==` does between two `Any` in Pekko: a key is equal to itself
  /// without a call of its own `Eq`.
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.inner, &other.inner)
      || self.inner.key_type_id() == other.inner.key_type_id() && self.inner.eq_inner(other.inner.as_ref())
  }
}

impl Eq for TimerKey {}

impl Hash for TimerKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.inner.hash_inner(state);
  }
}

impl fmt::Debug for TimerKey {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self.inner.as_ref(), formatter)
  }
}

impl fmt::Display for TimerKey {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    if let Some(s) = self.inner.as_any().downcast_ref::<String>() {
      formatter.write_str(s)
    } else if let Some(s) = self.inner.as_any().downcast_ref::<&'static str>() {
      formatter.write_str(s)
    } else {
      fmt::Debug::fmt(self.inner.as_ref(), formatter)
    }
  }
}
