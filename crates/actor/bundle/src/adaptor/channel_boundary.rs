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

//! The standard shard boundary of the actor system.

use core::time::Duration;
use std::hash::{BuildHasher, RandomState};
use std::process;
use std::sync::{Arc, Once};

use fraktor_actor_adaptor_std::shutdown_hooks::StdShutdownHooks;
use fraktor_actor_adaptor_std::{
  thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory},
  user_name, ChannelBoundary as StdChannelBoundary, StdProcessExit, StdThreadFactory, UnwindCatcher,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::pattern::seed_calculate_delay;
use fraktor_actor_port::shutdown_hook::ShutdownHooks;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::{DispatcherExecutorFactory, ProcessExit, ThreadFactory, Transport, WakeSignal};

/// Carries the messages that have no mailbox to go to over a
/// standard-library channel.
///
/// The channel itself is `fraktor_actor_adaptor_std::ChannelBoundary`, which
/// carries any value and knows nothing of the kernel. This type carries the
/// kernel's envelopes through it, and adds what a boundary of the standard
/// library offers a system: the platform's clock, the signal that wakes a
/// waiting thread, the catcher of a failing actor's panic, and exiting the
/// process after a fatal failure (#946, design §2.5).
pub struct ChannelBoundary {
  transport: StdChannelBoundary<Envelope>,
}

impl ChannelBoundary {
  /// Creates a boundary whose two ends are held by this one object.
  ///
  /// The first channel or Tokio boundary in a process seeds the back-off jitter of
  /// [`calculate_delay`](fraktor_actor_kernel::kernel::pattern::calculate_delay)
  /// from the standard library's per-process random keys, as Pekko's
  /// `ThreadLocalRandom` differs between processes.
  pub fn new() -> Self {
    seed_retry_jitter();
    Self { transport: StdChannelBoundary::new() }
  }
}

impl Default for ChannelBoundary {
  fn default() -> Self {
    Self::new()
  }
}

impl ShardBoundary for ChannelBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn exit_on_fatal_error(&self) {
    self.transport.exit_on_fatal_error();
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::new(StdProcessExit))
  }

  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(StdShutdownHooks::shared())
  }

  fn thread_factory(&self, system_name: &str) -> Option<Arc<dyn ThreadFactory>> {
    Some(Arc::new(StdThreadFactory::new(system_name)))
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(Arc::new(ForkJoinExecutorFactory::default_dispatcher()))
  }

  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(Arc::new(ForkJoinExecutorFactory::internal_dispatcher()))
  }

  fn blocking_io_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(Arc::new(ThreadPoolExecutorFactory::default_blocking_io_dispatcher()))
  }

  fn user_name(&self) -> Option<String> {
    user_name()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.transport.monotonic_time())
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(self.transport.wake_signal())
  }

  fn close(&self) {
    self.transport.close();
  }
}

/// Seeds the jitter of
/// [`calculate_delay`](fraktor_actor_kernel::kernel::pattern::calculate_delay)
/// once per process from the standard library's per-process random keys, as
/// Pekko's `ThreadLocalRandom` differs between processes.
pub(super) fn seed_retry_jitter() {
  static SEED_JITTER: Once = Once::new();
  SEED_JITTER.call_once(|| seed_calculate_delay(RandomState::new().hash_one(process::id())));
}
