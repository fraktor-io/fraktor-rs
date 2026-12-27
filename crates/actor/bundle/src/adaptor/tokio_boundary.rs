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

use core::time::Duration;
use std::io::{self, Write};
use std::process;
use std::sync::Arc;

use fraktor_actor_adaptor_std::shutdown_hooks::StdShutdownHooks;
use fraktor_actor_adaptor_std::{
  seed_retry_jitter,
  thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory},
  user_name, StdProcessExit, StdThreadSpawner, SystemClock, UnwindCatcher,
};
use fraktor_actor_adaptor_tokio::{dispatcher::TokioDispatcherExecutorFactory, TokioChannel, TokioSignal};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::pattern::seed_calculate_delay;
use fraktor_actor_port::shutdown_hook::ShutdownHooks;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{Clock, DispatcherExecutorFactory, ProcessExit, Transport, WakeSignal};
use tokio::runtime::Handle;

pub(super) struct TokioBoundary {
  transport: TokioChannel<Envelope>,
  wait_clock: SystemClock,
  /// Makes the executors of the default dispatcher, on a runtime where an actor
  /// that blocks leaves another worker to the rest of the application.
  workers: Option<TokioDispatcherExecutorFactory>,
}

impl TokioBoundary {
  /// The boundary of a system on the runtime of `handle`.
  pub(super) fn new(handle: &Handle) -> Self {
    seed_retry_jitter(seed_calculate_delay);
    let has_several_workers = handle.metrics().num_workers() > 1;
    Self {
      transport: TokioChannel::new(),
      wait_clock: SystemClock::new(),
      workers: has_several_workers.then(|| TokioDispatcherExecutorFactory::new(handle)),
    }
  }

  pub(super) fn signal(&self) -> Arc<TokioSignal> {
    self.transport.signal()
  }
}

impl ShardBoundary for TokioBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn exit_on_fatal_error(&self) {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    process::exit(-1)
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::new(StdProcessExit))
  }

  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(StdShutdownHooks::shared())
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(StdThreadSpawner))
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(match &self.workers {
      | Some(workers) => Arc::new(workers.clone()),
      | None => Arc::new(ForkJoinExecutorFactory::default_dispatcher()),
    })
  }

  fn runs_default_dispatcher(&self) -> bool {
    self.workers.is_some()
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
    Some(self.wait_clock.monotonic())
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
