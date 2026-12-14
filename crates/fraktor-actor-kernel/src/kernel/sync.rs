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

//! The reference-counted pointers the kernel shares values through.
//!
//! The kernel names `Arc` and `Weak` through these aliases so that it does not
//! assume atomic compare-and-set. Targets with pointer-sized atomics use
//! `alloc::sync`; the others use `portable_atomic_util`, whose atomics fall
//! back to a critical section that the adaptor provides.
//!
//! The kernel never assumes a kind of lock: a
//! [`LockFactory`](fraktor_actor_port::sync::LockFactory) that the adaptor
//! passes makes a [`RawLock`](fraktor_actor_port::sync::RawLock) for each
//! value the kernel guards, and the kernel reaches the value only through a
//! closed section (`LockCell::with`). [`SpinLockFactory`] is the kernel's
//! default for a system that one thread drives.

mod lock_cell;
mod owner_record;
mod reentrant_cell;
mod reentrant_monitor;
mod spin_lock_factory;
pub mod switch;

pub(crate) use lock_cell::{LockCell, StaticLockCell};
pub(crate) use owner_record::OwnerRecord;
pub(crate) use reentrant_cell::{Entered, ReentrantCell, Suspended};
pub(crate) use reentrant_monitor::ReentrantMonitor;
pub use spin_lock_factory::SpinLockFactory;

#[cfg(target_has_atomic = "ptr")]
use alloc::sync;

/// Target-portable `Arc` alias backed by `alloc::sync::Arc` on targets with pointer-sized atomics.
#[cfg(target_has_atomic = "ptr")]
pub type Arc<T> = sync::Arc<T>;

/// Target-portable `Arc` alias backed by `portable_atomic_util::Arc` on targets without
/// pointer-sized atomics.
#[cfg(not(target_has_atomic = "ptr"))]
pub type Arc<T> = portable_atomic_util::Arc<T>;

#[cfg(target_has_atomic = "ptr")]
pub(crate) type Weak<T> = sync::Weak<T>;
#[cfg(not(target_has_atomic = "ptr"))]
pub(crate) type Weak<T> = portable_atomic_util::Weak<T>;
