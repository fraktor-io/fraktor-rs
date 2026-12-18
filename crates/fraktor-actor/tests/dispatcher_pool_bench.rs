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

//! The speed of a system whose dispatchers run on pools of threads, for the
//! report of stage 5 of #234 (#256): P1 to P3 of design section 7.5. Run it
//! with `cargo test --release -p fraktor-actor --test dispatcher_pool_bench
//! -- --ignored --nocapture`. Speed is reported only; it never stops the
//! work.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory,
  thread_pool::{scaled_pool_size, ThreadPoolExecutorFactory},
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const MESSAGES: usize = 200_000;
const RUNS: usize = 7;
const LIMIT: Duration = Duration::from_secs(120);

/// Counts every message it takes.
struct Counter {
  handled: Arc<AtomicUsize>,
}

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.handled.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

/// A system whose default dispatcher runs on a pool of `threads` threads
/// with the default throughput, 5.
fn pooled_system(name: &str, threads: usize, dispatcher: &str, throughput: u32) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(threads).expect("at least one thread")));
  // The user guardian starts the actors in its turn on the default
  // dispatcher, so that dispatcher has an executor too: one thread, so that
  // only the measured pool is sized by the machine. When the measured
  // dispatcher is the default one, its registration replaces this one.
  let guardian = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, guardian, Throughput::new(5))
    .with_executor(dispatcher, pool, Throughput::new(throughput));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn await_count(handled: &AtomicUsize, expected: usize) {
  let limit = TestTimeFactor::from_env().dilated(LIMIT);
  let started = Instant::now();
  while handled.load(Ordering::Relaxed) < expected {
    assert!(started.elapsed() < limit, "only {} of {expected} messages arrived", handled.load(Ordering::Relaxed));
    thread::yield_now();
  }
}

fn median(mut samples: Vec<f64>) -> f64 {
  samples.sort_by(|a, b| a.partial_cmp(b).expect("samples are finite"));
  samples[samples.len() / 2]
}

/// P1: one sender thread tells one actor `MESSAGES` messages; the time per
/// message until the last one is handled.
fn bench_p1() -> f64 {
  let threads = scaled_pool_size(8, 1.0, 64);
  median(
    (0..RUNS)
      .map(|_| {
        let mut system = pooled_system("PoolBenchP1", threads, DEFAULT_DISPATCHER_ID, 5);
        let handled = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&handled);
        let actor = system.actor_of(Props::new(move || Counter { handled: Arc::clone(&counted) }));
        let sender = system.dead_letters();
        let started = Instant::now();
        for _ in 0..MESSAGES {
          actor.tell(1_u32, sender.clone());
        }
        await_count(&handled, MESSAGES);
        let per_message = started.elapsed().as_nanos() as f64 / MESSAGES as f64;
        system.terminate();
        per_message
      })
      .collect(),
  )
}

/// P2: eight sender threads tell 64 actors `MESSAGES` messages in all.
fn bench_p2() -> f64 {
  const SENDERS: usize = 8;
  const ACTORS: usize = 64;
  let threads = scaled_pool_size(8, 1.0, 64);
  median(
    (0..RUNS)
      .map(|_| {
        let mut system = pooled_system("PoolBenchP2", threads, DEFAULT_DISPATCHER_ID, 5);
        let handled = Arc::new(AtomicUsize::new(0));
        let actors: Vec<_> = (0..ACTORS)
          .map(|_| {
            let counted = Arc::clone(&handled);
            system.actor_of(Props::new(move || Counter { handled: Arc::clone(&counted) }))
          })
          .collect();
        let sender = system.dead_letters();
        let started = Instant::now();
        thread::scope(|scope| {
          for first in 0..SENDERS {
            let actors = &actors;
            let sender = sender.clone();
            scope.spawn(move || {
              for i in 0..MESSAGES / SENDERS {
                actors[(first + i * SENDERS) % ACTORS].tell(1_u32, sender.clone());
              }
            });
          }
        });
        await_count(&handled, MESSAGES / SENDERS * SENDERS);
        let per_message = started.elapsed().as_nanos() as f64 / MESSAGES as f64;
        system.terminate();
        per_message
      })
      .collect(),
  )
}

/// Answers `"done"` after `steps` messages, as the actors of
/// `ConsistencySpec` do, without the checks.
struct Stepper {
  handled: Arc<AtomicUsize>,
}

impl Actor for Stepper {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"done") {
      self.handled.fetch_add(1, Ordering::Relaxed);
    };
    Ok(())
  }
}

/// P3: the work of `ConsistencySpec` (scaledPoolSize(1, 1.5, 2000) + 1
/// actors, 10 000 steps each, throughput 1); the milliseconds it takes.
fn bench_p3() -> f64 {
  let threads = scaled_pool_size(1, 1.5, 2000);
  median(
    (0..RUNS)
      .map(|_| {
        let mut system = pooled_system("PoolBenchP3", threads, "consistency-dispatcher", 1);
        let done = Arc::new(AtomicUsize::new(0));
        let actors: Vec<_> = (0..=threads)
          .map(|_| {
            let counted = Arc::clone(&done);
            system.actor_of(
              Props::new(move || Stepper { handled: Arc::clone(&counted) }).with_dispatcher("consistency-dispatcher"),
            )
          })
          .collect();
        let sender = system.dead_letters();
        let started = Instant::now();
        for step in 0..10_000_i64 {
          for actor in &actors {
            actor.tell(step, sender.clone());
          }
        }
        for actor in &actors {
          actor.tell("done", sender.clone());
        }
        await_count(&done, actors.len());
        let millis = started.elapsed().as_secs_f64() * 1000.0;
        system.terminate();
        millis
      })
      .collect(),
  )
}

#[test]
#[ignore = "manual speed benchmark for design section 7.5 stage 5"]
#[expect(clippy::print_stdout, reason = "the report of stage 5 reads the BENCH records")]
fn stage5_bench_p1_to_p3() {
  println!("BENCH P1 {:.3}", bench_p1());
  println!("BENCH P2 {:.3}", bench_p2());
  println!("BENCH P3 {:.3}", bench_p3());
}
