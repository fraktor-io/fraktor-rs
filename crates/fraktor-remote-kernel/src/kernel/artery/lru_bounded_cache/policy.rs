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

//! Policy trait supplying hashing, computation, and cacheability hooks for
//! [`super::LruBoundedCache`] (`LruBoundedCache.scala:193-198`).

/// Supplies computation, hashing, and cacheability predicates for [`super::LruBoundedCache`].
pub trait LruCachePolicy<K, V> {
  /// Computes the value for `key` on a cache miss.
  fn compute(&mut self, key: &K) -> V;

  /// Returns a 32-bit hash for `key`.
  fn hash(&self, key: &K) -> i32;

  /// Returns `true` when `key` is eligible to be looked up and stored in the cache.
  fn is_key_cacheable(&self, key: &K) -> bool {
    let _key = key;
    true
  }

  /// Returns `true` when a computed `value` should be inserted into the cache.
  fn is_value_cacheable(&self, value: &V) -> bool {
    let _value = value;
    true
  }
}
