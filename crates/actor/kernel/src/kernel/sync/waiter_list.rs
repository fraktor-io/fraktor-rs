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

//! The callers that sleep until a value is free, in a list without a lock.

use alloc::boxed::Box;
use core::ptr;

use fraktor_actor_port::WakeSignal;
use portable_atomic::{AtomicPtr, Ordering};

use super::Arc;

#[cfg(test)]
#[path = "waiter_list_test.rs"]
mod tests;

/// The callers that sleep until something is free.
///
/// A caller must not sleep past the wake that it waits for. So it adds its
/// signal, then looks again whether what it waits for is free, and sleeps only
/// when it is not. Whoever frees it does that first, and calls
/// [`wake_all`](Self::wake_all) after. If the wake comes before the signal is
/// in the list, the second look finds it free. The signals come from the
/// execution host, so the list itself needs no lock and no spinning.
pub(crate) struct WaiterList {
  last: AtomicPtr<Waiter>,
}

struct Waiter {
  signal: Arc<dyn WakeSignal>,
  /// The exposed address of the waiter that was added before, or 0.
  ///
  /// It is no pointer, because `add` compares addresses only. Another context
  /// may free the waiter that `add` has found, and a new one may get its
  /// address before the exchange. The exchange then succeeds, and the new
  /// waiter is the right one to link to. But a pointer to the freed one may
  /// not be used for it.
  previous: usize,
}

impl WaiterList {
  /// Creates an empty list, in a `static` too.
  pub(crate) const fn new() -> Self {
    Self { last: AtomicPtr::new(ptr::null_mut()) }
  }

  /// Adds `signal`, which the next [`wake_all`](Self::wake_all) raises.
  pub(crate) fn add(&self, signal: Arc<dyn WakeSignal>) {
    let mut previous = self.last.load(Ordering::Relaxed);
    let waiter = Box::into_raw(Box::new(Waiter { signal, previous: previous.addr() }));
    // The waiter that is added next finds this one by its address.
    waiter.expose_provenance();
    // `Release` lets `wake_all` read the waiter. `Acquire` lets this caller
    // see what a `wake_all` that did not find it had freed before.
    while let Err(found) = self.last.compare_exchange_weak(previous, waiter, Ordering::AcqRel, Ordering::Relaxed) {
      previous = found;
      // SAFETY: `waiter` came from a box, and no exchange has shared it yet.
      unsafe { (*waiter).previous = previous.addr() };
    }
  }

  /// Empties the list and raises every signal that was in it.
  ///
  /// `notify` must not panic: the signals behind it would never be raised.
  pub(crate) fn wake_all(&self) {
    // An empty list is swapped too. A load that finds it empty would order
    // nothing, and a caller that adds its signal just after could miss that
    // what it waits for is free.
    // `Release` belongs to the `Acquire` in `add`, and the other way round.
    Self::take_apart(self.last.swap(ptr::null_mut(), Ordering::AcqRel), |signal| signal.notify());
  }

  fn take_apart(mut waiter: *mut Waiter, each: impl Fn(&dyn WakeSignal)) {
    while !waiter.is_null() {
      // SAFETY: `waiter` came from a box in `add`. It left the list with the
      // exchange that emptied it, or with the list, so nobody else has it.
      let Waiter { signal, previous } = *unsafe { Box::from_raw(waiter) };
      each(&*signal);
      // The waiter that has this address now is still in the list that was
      // taken, and `add` has exposed it.
      waiter = ptr::with_exposed_provenance_mut(previous);
    }
  }
}

impl Drop for WaiterList {
  fn drop(&mut self) {
    // Nobody waits any more: only signals of callers that did not have to
    // sleep are left.
    Self::take_apart(self.last.load(Ordering::Relaxed), |_| {});
  }
}
