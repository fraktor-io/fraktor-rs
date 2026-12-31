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

//! Reference-counted pointers and closed-section lock cell for the stream kernel.

mod clone_cell;
mod clone_slot;
mod lock_cell;

use alloc::sync;

pub(crate) use clone_cell::CloneCell;
pub(crate) use clone_slot::CloneSlot;
pub use lock_cell::LockCell;

/// Target-portable `Arc` alias (`alloc::sync::Arc` when pointer atomics exist).
#[cfg(target_has_atomic = "ptr")]
pub type Arc<T> = sync::Arc<T>;

/// Target-portable `Arc` alias backed by `portable-atomic-util` on targets without pointer atomics.
#[cfg(not(target_has_atomic = "ptr"))]
pub type Arc<T> = portable_atomic_util::Arc<T>;

/// Target-portable `Weak` alias (`alloc::sync::Weak` when pointer atomics exist).
#[cfg(target_has_atomic = "ptr")]
pub type Weak<T> = sync::Weak<T>;

/// Target-portable `Weak` alias backed by `portable-atomic-util` on targets without pointer
/// atomics.
#[cfg(not(target_has_atomic = "ptr"))]
pub type Weak<T> = portable_atomic_util::Weak<T>;
