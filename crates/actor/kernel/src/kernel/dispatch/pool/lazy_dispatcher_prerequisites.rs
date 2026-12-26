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

//! What the system gives a thread pool dispatcher.

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::actor::scheduler::WeakScheduler;

/// What a [`LazyDispatcherExecutor`](super::LazyDispatcherExecutor) takes from
/// its system, as a dispatcher of Pekko takes it from the
/// `DispatcherPrerequisites`.
pub(crate) struct LazyDispatcherPrerequisites<'a> {
  /// Counts the time until an idle dispatcher shuts its executor down.
  pub(crate) scheduler: WeakScheduler,
  /// Makes the lock of the dispatcher.
  pub(crate) locks: &'a dyn LockFactory,
}
