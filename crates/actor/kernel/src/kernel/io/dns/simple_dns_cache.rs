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
use alloc::vec::Vec;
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
#[derive(Default)]
struct CacheEntries {
  queue: BTreeMap<CacheDeadline, Resolve>,
  cache: BTreeMap<Resolve, CacheEntry>,
}

impl CacheEntries {
  /// Puts `entry` in the place of the one that `request` had, which it returns. The old deadline stays in
  /// the index.
  fn put(&mut self, request: Resolve, entry: CacheEntry) -> Option<CacheEntry> {
    self.queue.entry(entry.until).or_insert_with(|| request.clone());
    self.cache.insert(request, entry)
  }

  /// Takes every deadline that is over at `now_millis` out of the index, and removes and returns the entry
  /// of its request when that entry is expired as well.
  fn sweep(&mut self, now_millis: i64) -> Vec<CacheEntry> {
    let mut swept = Vec::new();
    while let Some(first) = self.queue.first_entry() {
      if first.key().is_live_at(now_millis) {
        break;
      }
      let request = first.remove();
      if self.cache.get(&request).is_some_and(|entry| !entry.until.is_live_at(now_millis)) {
        swept.extend(self.cache.remove(&request));
      }
    }
    swept
  }
}

/// Keeps the answers to DNS requests for as long as their [`CachePolicy`] says.
///
/// Mirrors `org.apache.pekko.io.SimpleDnsCache`. An expired answer is not given any more, also when
/// [`cleanup`](Self::cleanup) has not run yet. Times are whole milliseconds since the cache was made.
pub struct SimpleDnsCache {
  clock: Arc<dyn Clock>,
  start: Duration,
  entries: LockCell<CacheEntries>,
}

impl SimpleDnsCache {
  /// Makes an empty cache that reads the time from `clock` and guards its entries with a lock of `locks`.
  #[must_use]
  pub fn new(clock: Arc<dyn Clock>, locks: &dyn LockFactory) -> Self {
    let start = clock.monotonic();
    Self { clock, start, entries: LockCell::new(locks.new_lock(), "SimpleDnsCache::entries", CacheEntries::default()) }
  }

  /// Returns the answer to `request` when one was put and is not expired.
  #[must_use]
  pub fn cached(&self, request: &Resolve) -> Option<Arc<Resolved>> {
    let (answer, until) =
      self.entries.with(|entries| entries.cache.get(request).map(|entry| (Arc::clone(&entry.answer), entry.until)))?;
    until.is_live_at(self.now_millis()).then_some(answer)
  }

  /// Keeps `answer` for `request` as `ttl` says, in the place of the answer that `request` had.
  ///
  /// Only a resolver puts answers in: the original's `put` is `private[io]`.
  pub fn put(&self, request: Resolve, answer: Arc<Resolved>, ttl: CachePolicy) {
    let lifetime = match ttl {
      | CachePolicy::Never => CacheLifetime::Never,
      | CachePolicy::Forever => CacheLifetime::Forever,
      | CachePolicy::Ttl(ttl) => CacheLifetime::Millis(whole_millis(ttl.value())),
    };
    let entry = CacheEntry { answer, until: lifetime.deadline(self.now_millis()) };
    let replaced = self.entries.with(|entries| entries.put(request, entry));
    drop(replaced);
  }

  /// Removes expired answers.
  pub fn cleanup(&self) {
    let now_millis = self.now_millis();
    let swept = self.entries.with(|entries| entries.sweep(now_millis));
    drop(swept);
  }

  fn now_millis(&self) -> i64 {
    whole_millis(self.clock.monotonic().saturating_sub(self.start))
  }
}

/// The whole milliseconds of `duration`, or the largest number there is.
fn whole_millis(duration: Duration) -> i64 {
  i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}
