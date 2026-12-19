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

//! The dispatcher prerequisites of a system on the standard library's threads.

use std::sync::Arc;

use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, StdLockFactory};
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;

/// Returns the prerequisites of a system whose dispatchers run on the
/// standard library's threads: a waiter sleeps on a condition variable, and a
/// thread that waits for one of the kernel's locks (`StdLockFactory`) sleeps
/// after a short spin instead of spinning until the holder lets it go.
pub fn std_dispatcher_prerequisites() -> DispatcherPrerequisites {
  DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)).with_lock_factory(Arc::new(StdLockFactory))
}
