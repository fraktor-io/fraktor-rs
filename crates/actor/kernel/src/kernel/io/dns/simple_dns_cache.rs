// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The answers to DNS requests, each kept until its deadline.

use alloc::collections::BTreeMap;
use core::mem::swap;
use core::time::Duration;

use fraktor_actor_domain::dns::{CacheDeadline, CacheLifetime};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::Clock;

use super::dns_protocol::{Resolve, Resolved};
use super::settings::CachePolicy;
use crate::kernel::sync::{Arc, LockCell};

/// An answer and the time until which it is given.
///
/// Mirrors `SimpleDnsCache.CacheEntry`.
#[derive(Clone)]
struct CacheEntry {
  answer: Arc<Resolved>,
  until: CacheDeadline,
}

/// The entries, and the index by which a sweep finds the expired ones.
///
/// Mirrors `SimpleDnsCache.Cache`. The original orders the entries of its index by their deadline alone,
/// and a set keeps the element that it has when an equal one is added. So the index names one request for
/// each deadline, the first one, and a sweep does not find another request with the same deadline. That
/// request is not answered after its deadline either.
#[derive(Clone, Default)]
struct Cache {
  queue: BTreeMap<CacheDeadline, Resolve>,
  entries: BTreeMap<Resolve, CacheEntry>,
}

impl Cache {
  /// Replaces the answer but leaves its old deadline in the index.
  fn put(&self, request: &Resolve, entry: CacheEntry) -> Self {
    let mut next = self.clone();
    next.queue.entry(entry.until).or_insert_with(|| request.clone());
    next.entries.insert(request.clone(), entry);
    next
  }

  /// Removes each due deadline and its answer if the answer has also expired.
  fn sweep(&self, now_millis: i64) -> Self {
    let mut next = self.clone();
    while let Some(first) = next.queue.first_entry() {
      if first.key().is_live_at(now_millis) {
        break;
      }
      let request = first.remove();
      if next.entries.get(&request).is_some_and(|entry| !entry.until.is_live_at(now_millis)) {
        next.entries.remove(&request);
      }
    }
    next
  }
}

/// Keeps the answers to DNS requests for as long as their [`CachePolicy`] says.
///
/// Mirrors `org.apache.pekko.io.SimpleDnsCache`. An expired answer is not given any more, also when
/// [`cleanup`](Self::cleanup) has not run yet. Times are whole milliseconds since the cache was made.
pub struct SimpleDnsCache {
  clock: Arc<dyn Clock>,
  start: Duration,
  cache: LockCell<Arc<Cache>>,
}

impl SimpleDnsCache {
  /// Makes an empty cache. The lock guards only the pointer to the current snapshot.
  #[must_use]
  pub fn new(clock: Arc<dyn Clock>, locks: &dyn LockFactory) -> Self {
    let start = clock.monotonic();
    Self { clock, start, cache: LockCell::new(locks.new_lock(), "SimpleDnsCache::cache", Arc::new(Cache::default())) }
  }

  /// Returns the answer to `request` when one was put and is not expired.
  #[must_use]
  pub fn cached(&self, request: &Resolve) -> Option<Arc<Resolved>> {
    let snapshot = self.snapshot();
    let entry = snapshot.entries.get(request)?;
    entry.until.is_live_at(self.now_millis()).then(|| Arc::clone(&entry.answer))
  }

  /// Keeps `answer` for `request` as `ttl` says, in the place of the answer that `request` had.
  ///
  /// Only a resolver puts answers in: the original's `put` is `private[io]`.
  pub fn put(&self, request: Resolve, answer: Arc<Resolved>, ttl: CachePolicy) {
    self.update(|cache| {
      let until = match ttl {
        | CachePolicy::Never => CacheLifetime::Never.deadline(self.now_millis()),
        | CachePolicy::Forever => CacheLifetime::Forever.deadline(0),
        | CachePolicy::Ttl(ttl) => CacheLifetime::Millis(whole_millis(ttl.value())).deadline(self.now_millis()),
      };
      cache.put(&request, CacheEntry { answer: Arc::clone(&answer), until })
    });
  }

  /// Removes expired answers.
  pub fn cleanup(&self) {
    self.update(|cache| cache.sweep(self.now_millis()));
  }

  fn snapshot(&self) -> Arc<Cache> {
    self.cache.with(|current| Arc::clone(current))
  }

  fn update(&self, edit: impl Fn(&Cache) -> Cache) {
    loop {
      let snapshot = self.snapshot();
      let mut next = Arc::new(edit(&snapshot));
      // Swap so both retired and rejected snapshots drop after the lock is released.
      let published = self.cache.with(|current| {
        if !Arc::ptr_eq(current, &snapshot) {
          return false;
        }
        swap(current, &mut next);
        true
      });
      if published {
        return;
      }
    }
  }

  fn now_millis(&self) -> i64 {
    whole_millis(self.clock.monotonic().saturating_sub(self.start))
  }
}

/// The whole milliseconds of `duration`, or the largest number there is.
fn whole_millis(duration: Duration) -> i64 {
  i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
