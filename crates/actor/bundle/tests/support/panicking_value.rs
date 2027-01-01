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

//! Values of the user that go into a setup of the kernel, and whose `Drop` panics (#4028).

use std::num::NonZeroUsize;
use std::panic::panic_any;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_adaptor_std::StdLockFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref_provider::{
  ActorRefProvider, ActorRefProviderFactory, LocalActorRefProvider,
};
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::logging::{InitializeLogger, LoggerInitialized, LoggerSpec};
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::MessageDispatcherInterceptor;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, WakeSignal, WakeSignalFactory,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// The numbers of the values that have been dropped, in their order, and how many of their panics
/// somebody has caught.
#[derive(Debug, Default)]
struct Seen {
  dropped: Vec<usize>,
  caught: usize,
}

/// What is known about the values that share it.
#[derive(Clone, Debug, Default)]
pub struct Drops(Arc<(Mutex<Seen>, Condvar)>);

impl Drops {
  fn note(&self, change: impl FnOnce(&mut Seen)) {
    change(&mut self.0 .0.lock().unwrap_or_else(PoisonError::into_inner));
    self.0 .1.notify_all();
  }

  /// Waits until `count` values are gone and their panics are caught, and returns the numbers of the
  /// values that are gone by then. The last owner of a value may be a thread of the system.
  pub fn after(&self, count: usize) -> Vec<usize> {
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
    let seen = self.0 .0.lock().unwrap_or_else(PoisonError::into_inner);
    let seen = self.0 .1.wait_timeout_while(seen, limit, |seen| seen.caught < count);
    let mut dropped = seen.unwrap_or_else(PoisonError::into_inner).0.dropped.clone();
    dropped.sort_unstable();
    dropped
  }
}

/// The panic of a value that goes. Whoever catches it drops it.
struct Panic(Drops);

impl Drop for Panic {
  fn drop(&mut self) {
    self.0.note(|seen| seen.caught += 1);
  }
}

/// A value whose drop notes its number and panics. It can take the place of every value that the
/// user gives to a setup of the kernel, and a closure of the user can own it.
#[derive(Debug)]
pub struct PanickingValue {
  number: usize,
  drops: Drops,
}

impl PanickingValue {
  pub fn new(number: usize, drops: &Drops) -> Self {
    Self { number, drops: drops.clone() }
  }

  /// Makes the closure around it own the whole value.
  pub fn stay(_value: &Self) {}

  /// Returns the description of a logger, which owns the value.
  pub fn into_logger(self) -> LoggerSpec {
    LoggerSpec::for_actor::<SilentLogger>(Props::new(move || {
      Self::stay(&self);
      SilentLogger
    }))
  }
}

/// A logger that only says that it is ready.
struct SilentLogger;

impl Actor for SilentLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
    }
    Ok(())
  }
}

impl Drop for PanickingValue {
  fn drop(&mut self) {
    self.drops.note(|seen| seen.dropped.push(self.number));
    panic_any(Panic(self.drops.clone()));
  }
}

impl TaskExecutor for PanickingValue {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

impl ActorRefProviderFactory for PanickingValue {
  fn create(&self, local: LocalActorRefProvider) -> Result<Arc<dyn ActorRefProvider>, ConfigurationError> {
    Ok(Arc::new(local))
  }
}

impl WakeSignalFactory for PanickingValue {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    CondvarSignalFactory.new_signal()
  }
}

impl LockFactory for PanickingValue {
  fn new_lock(&self) -> Box<dyn RawLock> {
    StdLockFactory.new_lock()
  }
}

impl DispatcherExecutorFactory for PanickingValue {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    ThreadPoolExecutorFactory::new(NonZeroUsize::MIN).create(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    ThreadPoolExecutorFactory::new(NonZeroUsize::MIN).create_pinned(name)
  }
}

impl MessageDispatcherInterceptor for PanickingValue {}
