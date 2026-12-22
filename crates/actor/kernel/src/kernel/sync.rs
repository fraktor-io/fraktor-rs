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

use core::mem::ManuallyDrop;
use core::task::{RawWaker, RawWakerVTable, Waker};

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

/// Target-portable equivalent of `alloc::task::Wake` backed by [`Arc`].
pub(crate) trait ArcWake: Send + Sync + 'static {
  /// Wakes the task associated with this waker without consuming the `Arc`.
  fn wake_by_ref(&self);
}

/// Converts an [`Arc`] implementing [`ArcWake`] into a [`Waker`] without
/// requiring `alloc::task::Wake` (unavailable on `not(target_has_atomic = "ptr")`).
pub(crate) fn into_waker<T: ArcWake>(waker: Arc<T>) -> Waker {
  let raw = RawWaker::new(Arc::into_raw(waker).cast::<()>(), waker_vtable::<T>());
  // SAFETY: `raw` owns one strong count of `Arc<T>`, and every vtable entry
  // preserves its reference count invariants.
  unsafe { Waker::from_raw(raw) }
}

fn waker_vtable<T: ArcWake>() -> &'static RawWakerVTable {
  &RawWakerVTable::new(clone_raw::<T>, wake_raw::<T>, wake_by_ref_raw::<T>, drop_raw::<T>)
}

unsafe fn clone_raw<T: ArcWake>(data: *const ()) -> RawWaker {
  // SAFETY: `data` was produced by `Arc::into_raw` and remains live here.
  let waker = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<T>()) });
  RawWaker::new(Arc::into_raw(Arc::clone(&waker)).cast::<()>(), waker_vtable::<T>())
}

unsafe fn wake_raw<T: ArcWake>(data: *const ()) {
  // SAFETY: `data` transfers one owned strong count from `RawWaker`.
  let waker = unsafe { Arc::from_raw(data.cast::<T>()) };
  waker.wake_by_ref();
}

unsafe fn wake_by_ref_raw<T: ArcWake>(data: *const ()) {
  // SAFETY: `data` was produced by `Arc::into_raw` and remains borrowed here.
  let waker = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<T>()) });
  waker.wake_by_ref();
}

unsafe fn drop_raw<T: ArcWake>(data: *const ()) {
  // SAFETY: `data` transfers the last owned strong count for this `RawWaker`.
  drop(unsafe { Arc::from_raw(data.cast::<T>()) });
}
