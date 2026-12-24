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

//! Why a lock was not taken.

/// Why [`RawLock::try_acquire`](crate::sync::RawLock::try_acquire) took
/// nothing.
///
/// The kernel waits for a lock that is `Held`, or gives up where it must not
/// wait. A lock that runs `SectionsOnly` may be free, so the kernel asks it
/// with `try_lock`.
// `Ok(())` is a zero as wide as a register next to these two, so that a take
// of a free lock tests it with one instruction (#2379).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum AcquireRefusal {
  /// Someone holds the lock, on another thread or further out on the caller's
  /// own stack.
  Held = 1,
  /// The lock only runs closed sections, and did not look whether it is free.
  SectionsOnly = 2,
}
