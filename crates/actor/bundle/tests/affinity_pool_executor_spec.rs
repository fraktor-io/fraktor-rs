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

//! End-to-end `ActorSystem` integration test verifying that repeated messages
//! to the same actor (each creating a fresh `Runnable` ticket in the kernel)
//! are consistently pinned to the same `AffinityPoolExecutor` worker thread
//! via the real mailbox affinity key (#2695).

use std::{
  collections::HashSet,
  env,
  num::NonZeroUsize,
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ForkJoinExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};

fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.parse::<f64>().ok())
    .filter(|&value| value.is_finite() && value > 0.0)
    .unwrap_or(1.0);
  base.mul_f64(factor)
}

struct ThreadRecorder {
  tx: mpsc::Sender<String>,
}

impl Actor for ThreadRecorder {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    let name = thread::current().name().unwrap_or("").to_owned();
    let _ = self.tx.send(name);
    Ok(())
  }
}

#[test]
fn affinity_pool_pins_repeated_mailbox_runs_to_same_worker_thread_end_to_end() {
  let affinity_id = "myapp.affinity-dispatcher";
  let affinity_settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::AffinityPool)
    .with_parallelism_min(4)
    .with_parallelism_factor(1.0)
    .with_parallelism_max(4)
    .with_task_queue_size(64);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: affinity_id.into(), kind: DispatcherKind::ForkJoin }])
    .with_executor_settings(affinity_id, affinity_settings)
    .with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).unwrap())),
      Throughput::new(5),
    );
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("AffinityPoolSpec", Arc::new(ChannelBoundary::new()), setup);

  let mut actors = Vec::new();
  let mut receivers = Vec::new();
  for _ in 0..4 {
    let (tx, rx) = mpsc::channel();
    let props = Props::new(move || ThreadRecorder { tx: tx.clone() }).with_dispatcher(affinity_id);
    let actor = system.actor_of(props);
    actors.push(actor);
    receivers.push(rx);
  }

  let mut distinct_workers = HashSet::new();
  for (i, (actor, rx)) in actors.iter().zip(receivers.iter()).enumerate() {
    let mut seen_threads = HashSet::new();
    // Send 15 sequential messages (waiting for each reply so every message
    // schedules a brand-new `Runnable` ticket in the kernel).
    for step in 0..15_u32 {
      actor.tell(Message::new(step), actor.no_sender());
      let worker_name = rx
        .recv_timeout(dilated(Duration::from_secs(5)))
        .unwrap_or_else(|e| panic!("actor-{i} step {step} timed out: {e}"));
      assert!(
        worker_name.starts_with("AffinityPoolSpec-myapp.affinity-dispatcher-"),
        "unexpected worker thread name: {worker_name}"
      );
      seen_threads.insert(worker_name);
    }
    assert_eq!(
      seen_threads.len(),
      1,
      "actor-{i} mailbox runs must stay pinned to one AffinityPool worker thread, observed: {seen_threads:?}"
    );
    distinct_workers.extend(seen_threads);
  }

  assert_eq!(
    distinct_workers.len(),
    4,
    "4 actors on a 4-worker AffinityPool with FairDistributionHashCache must distribute across all 4 workers: {distinct_workers:?}"
  );

  system.terminate();
}
