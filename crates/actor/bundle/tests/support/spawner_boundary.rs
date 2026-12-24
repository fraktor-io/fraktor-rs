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

//! The boundary of a system whose threads the test starts.

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{DispatcherExecutorFactory, ProcessExit, WakeSignal};

/// The [`ChannelBoundary`] of a test with another [`ThreadSpawner`] and another
/// [`ProcessExit`]. It takes no part in the shutdown hooks of the process.
pub(crate) struct SpawnerBoundary {
  channel: ChannelBoundary,
  threads: Arc<dyn ThreadSpawner>,
  process_exit: Option<Arc<dyn ProcessExit>>,
}

impl SpawnerBoundary {
  pub(crate) fn new(
    channel: ChannelBoundary,
    threads: Arc<dyn ThreadSpawner>,
    process_exit: Option<Arc<dyn ProcessExit>>,
  ) -> Self {
    Self { channel, threads, process_exit }
  }
}

impl ShardBoundary for SpawnerBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.channel.failure_catcher()
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    self.process_exit.clone()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::clone(&self.threads))
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.channel.default_dispatcher_executor_factory()
  }

  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.channel.internal_dispatcher_executor_factory()
  }

  fn blocking_io_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.channel.blocking_io_dispatcher_executor_factory()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.channel.wake_signal()
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}
