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

//! The locks of a system whose setup names a lock factory (#2325).

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory, StdLockFactory,
};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_testkit::test_kit_extension::TestKitSettings;

const SENDERS: usize = 4;
const PER_SENDER: usize = 2_000;

struct CountingLocks {
  made: Arc<AtomicUsize>,
}

impl LockFactory for CountingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    self.made.fetch_add(1, Ordering::Relaxed);
    StdLockFactory.new_lock()
  }
}

struct Collector {
  seen: Arc<Mutex<mpsc::Sender<(usize, usize)>>>,
}

impl Actor for Collector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(pair) = message.downcast_ref::<(usize, usize)>() {
      self.seen.lock().unwrap().send(*pair).unwrap();
    }
    Ok(())
  }
}

fn pooled_system(name: &str, prerequisites: DispatcherPrerequisites) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn the_kernel_takes_the_locks_of_the_factory_the_prerequisites_name() {
  let made = Arc::new(AtomicUsize::new(0));
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))
    .with_lock_factory(Arc::new(CountingLocks { made: Arc::clone(&made) }));
  let mut system = pooled_system("LocksNamed", prerequisites);
  let at_start = made.load(Ordering::Relaxed);
  assert!(at_start > 0, "the system's shared tables and actor tree take the named locks");
  let (seen, rx) = mpsc::channel();
  let seen = Arc::new(Mutex::new(seen));
  let collector = system.actor_of(Props::new(move || Collector { seen: Arc::clone(&seen) }));
  assert!(made.load(Ordering::Relaxed) > at_start, "the new actor's mailbox and queue take the named locks");
  collector.tell((0_usize, 0_usize), system.dead_letters());
  let wait = TestKitSettings::from_system(&system).dilated(Duration::from_secs(10));
  assert_eq!(rx.recv_timeout(wait), Ok((0, 0)));
}

#[test]
fn many_senders_reach_one_actor_in_order_on_the_std_locks() {
  let mut system = pooled_system("LocksStd", std_dispatcher_prerequisites());
  let (seen, rx) = mpsc::channel();
  let seen = Arc::new(Mutex::new(seen));
  let collector = system.actor_of(Props::new(move || Collector { seen: Arc::clone(&seen) }));
  let senders: Vec<_> = (0..SENDERS)
    .map(|sender| {
      let collector = collector.clone();
      let dead_letters = system.dead_letters();
      thread::spawn(move || {
        for seq in 0..PER_SENDER {
          collector.tell((sender, seq), dead_letters.clone());
        }
      })
    })
    .collect();
  for sender in senders {
    sender.join().unwrap();
  }
  let wait = TestKitSettings::from_system(&system).dilated(Duration::from_secs(10));
  let mut next = [0_usize; SENDERS];
  for _ in 0..SENDERS * PER_SENDER {
    let (sender, seq) = rx.recv_timeout(wait).expect("every message reaches the actor");
    assert_eq!(seq, next[sender], "sender {sender}'s messages arrive in the order it sent them");
    next[sender] += 1;
  }
  assert_eq!(next, [PER_SENDER; SENDERS]);
}
