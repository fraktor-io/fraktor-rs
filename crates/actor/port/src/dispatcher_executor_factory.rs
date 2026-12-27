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

//! The port that makes the executor of a dispatcher.

use alloc::boxed::Box;

use crate::dispatcher_executor::DispatcherExecutor;
use crate::executor::{ExecutorKind, ExecutorSettings};
use crate::thread::ThreadNumbers;

/// Makes the executor a dispatcher runs its mailboxes on.
///
/// Plays the part of Pekko's `ExecutorServiceFactoryProvider`
/// (`AbstractDispatcher.scala`), which a dispatcher's configurator asks for
/// the `ExecutorService` of the dispatcher. The kernel cannot start threads,
/// and the names of the threads (`<system name>-<dispatcher id>`, as Pekko's
/// `MonitorableThreadFactory` names them) are known only once the system
/// starts, so a system takes the way to make the executor and makes it then.
pub trait DispatcherExecutorFactory: Send + Sync {
  /// Returns a new executor whose threads are named after `name`.
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor>;

  /// Returns a new executor named after `name`, applying the executor kind and
  /// the settings of the executor in `settings` ahead of this factory's defaults
  /// (`Dispatchers.scala:218-232`).
  ///
  /// A factory panics when it cannot make an executor with `settings`. The
  /// dispatcher asks for its executor when it is first used, so a mistake in the
  /// settings of a dispatcher that nobody uses does no harm, as in Pekko
  /// (`Dispatcher.scala:52-54`).
  ///
  /// The default implementation delegates to [`create`](Self::create), so
  /// factories that take no settings continue to work unchanged.
  fn create_with_settings(&self, name: &str, _settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }

  /// Returns a new executor of one thread named after `name`, for one actor
  /// of a pinned dispatcher.
  ///
  /// Mirrors `PinnedDispatcher` with a default `ThreadPoolConfig`, whose
  /// `corePoolSize` and `maxPoolSize` it sets to one (`Dispatchers.scala:392`,
  /// `PinnedDispatcher.scala:39-41`). It has no default, so that a factory of
  /// executors with more threads cannot run a pinned actor on all of them.
  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor>;

  /// Returns a new executor of one thread named after `name`, for one actor of a
  /// pinned dispatcher whose section `settings` this factory makes
  /// [thread pools](Self::makes_thread_pool) of.
  ///
  /// The thread follows `keep-alive-time`, `allow-core-timeout` and the task queue
  /// of the section, whatever sizes that has (`Dispatchers.scala:383-385`,
  /// `PinnedDispatcher.scala:39-41`).
  ///
  /// The default implementation delegates to [`create_pinned`](Self::create_pinned),
  /// so factories that take no settings continue to work unchanged.
  fn create_pinned_with_settings(&self, name: &str, _settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.create_pinned(name)
  }

  /// Returns whether the executor that [`create_with_settings`](Self::create_with_settings)
  /// makes for `settings` is a `thread-pool-executor`.
  ///
  /// A pinned dispatcher takes its settings from that executor only. For any other
  /// one the system publishes a warning and uses
  /// [`create_pinned`](Self::create_pinned) (`Dispatchers.scala:383-393`).
  ///
  /// By default this is what the name in `settings` says.
  fn makes_thread_pool(&self, settings: &ExecutorSettings) -> bool {
    settings.executor == Some(ExecutorKind::ThreadPool)
  }

  /// Returns a factory of the same executors whose threads take their numbers
  /// from `numbers`, or `None` when the threads of its executors have no such
  /// numbers.
  ///
  /// A system asks each factory once, before it makes an executor, so that the
  /// threads of all its executors are numbered in one row. Pekko hands the
  /// thread factory of the system to each configurator for that
  /// (`AbstractDispatcher.scala:517-520`). A factory that passes its calls on to
  /// another one passes this call on too.
  fn numbered_by(&self, _numbers: Box<dyn ThreadNumbers>) -> Option<Box<dyn DispatcherExecutorFactory>> {
    None
  }
}
