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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala
//
// The two cases under `"Cache" should` are kept as one test each, with the original name as a comment.
// The original overrides `clock()` of the cache with an `AtomicLong` of milliseconds. The port gives
// the cache a `Clock` that the test sets, and sets it back where the original does.

use core::net::{IpAddr, Ipv4Addr};
use core::time::Duration;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor_kernel::kernel::io::dns::dns_protocol::{Resolve, Resolved};
use fraktor_actor_kernel::kernel::io::dns::dns_resource_records::ResourceRecord;
use fraktor_actor_kernel::kernel::io::dns::settings::{CachePolicy, Ttl};
use fraktor_actor_kernel::kernel::io::dns::SimpleDnsCache;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

#[derive(Default)]
struct LocalClock {
  millis: AtomicU64,
  pause: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

impl LocalClock {
  fn set(&self, millis: u64) {
    self.millis.store(millis, Ordering::Relaxed);
  }

  fn pause_next_read(&self) -> (Receiver<()>, Sender<()>) {
    let (paused, wait) = channel();
    let (resume, resumed) = channel();
    *self.pause.lock().unwrap() = Some((paused, resumed));
    (wait, resume)
  }
}

impl Clock for LocalClock {
  fn monotonic(&self) -> Duration {
    let now = Duration::from_millis(self.millis.load(Ordering::Relaxed));
    let pause = self.pause.lock().unwrap().take();
    if let Some((paused, resumed)) = pause {
      paused.send(()).unwrap();
      resumed.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("resume clock read");
    }
    now
  }
}

/// A cache that holds one entry for `test.local` for 5000 ms from the time 0, its clock, and the entry.
fn cache_with_entry() -> (SimpleDnsCache, Arc<LocalClock>, Arc<Resolved>) {
  let local_clock = Arc::new(LocalClock::default());
  let cache = SimpleDnsCache::new(Arc::<LocalClock>::clone(&local_clock), &SpinLockFactory);
  let ttl = Ttl::from_positive(Duration::from_millis(5000)).expect("a positive duration");
  let record = ResourceRecord::A { name: "test.local".into(), ttl, ip: IpAddr::V4(Ipv4Addr::LOCALHOST) };
  let cache_entry = Arc::new(Resolved::new("test.local", vec![record]));
  cache.put(Resolve::new("test.local"), Arc::clone(&cache_entry), CachePolicy::Ttl(ttl));
  (cache, local_clock, cache_entry)
}

// "not reply with expired but not yet swept out entries"
#[test]
fn not_reply_with_expired_but_not_yet_swept_out_entries() {
  let (cache, local_clock, cache_entry) = cache_with_entry();

  assert_eq!(cache.cached(&Resolve::new("test.local")), Some(Arc::clone(&cache_entry)));
  local_clock.set(4999);
  assert_eq!(cache.cached(&Resolve::new("test.local")), Some(cache_entry));
  local_clock.set(5000);
  assert_eq!(cache.cached(&Resolve::new("test.local")), None);
}

// "sweep out expired entries on cleanup()"
#[test]
fn sweep_out_expired_entries_on_cleanup() {
  let (cache, local_clock, cache_entry) = cache_with_entry();

  assert_eq!(cache.cached(&Resolve::new("test.local")), Some(Arc::clone(&cache_entry)));
  local_clock.set(5000);
  assert_eq!(cache.cached(&Resolve::new("test.local")), None);
  local_clock.set(0);
  assert_eq!(cache.cached(&Resolve::new("test.local")), Some(cache_entry));
  local_clock.set(5000);
  cache.cleanup();
  assert_eq!(cache.cached(&Resolve::new("test.local")), None);
  local_clock.set(0);
  assert_eq!(cache.cached(&Resolve::new("test.local")), None);
}

#[test]
fn cleanup_keeps_its_snapshot_while_readers_and_writers_proceed() {
  let (cache, clock, original) = cache_with_entry();
  let old = Arc::downgrade(&original);
  let request = Resolve::new("test.local");
  let replacement = Arc::new(Resolved::new("test.local", Vec::new()));
  clock.set(5000);
  let (paused, resume) = clock.pause_next_read();
  thread::scope(|scope| {
    scope.spawn(|| cache.cleanup());
    paused.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("cleanup reads the clock");
    clock.set(0);
    assert_eq!(cache.cached(&request), Some(original));
    cache.put(request.clone(), Arc::clone(&replacement), CachePolicy::Forever);
    let retained = old.upgrade().is_some();
    resume.send(()).unwrap();
    assert!(retained, "cleanup must still hold the original snapshot");
  });
  assert!(old.upgrade().is_none(), "cleanup released its stale snapshot");
  assert_eq!(cache.cached(&request), Some(replacement));
}

#[test]
fn put_retries_after_cleanup_with_a_fresh_deadline() {
  let (cache, clock, _) = cache_with_entry();
  let ttl = Ttl::from_positive(Duration::from_millis(2)).unwrap();
  let answer = Arc::new(Resolved::new("new.local", Vec::new()));
  let (paused, resume) = clock.pause_next_read();
  thread::scope(|scope| {
    scope.spawn(|| cache.put(Resolve::new("new.local"), Arc::clone(&answer), CachePolicy::Ttl(ttl)));
    paused.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("put reads the clock");
    clock.set(5000);
    cache.cleanup();
    resume.send(()).unwrap();
  });
  clock.set(5001);
  assert_eq!(cache.cached(&Resolve::new("new.local")), Some(answer));
  clock.set(0);
  assert_eq!(cache.cached(&Resolve::new("test.local")), None);
}
