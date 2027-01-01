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

//! Values of the user that always panic as they are dropped, and what is known of them.

use alloc::{boxed::Box, collections::BTreeSet, sync::Arc};
use core::{
  any::Any,
  cmp::Ordering,
  fmt,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering},
};
use std::{panic::resume_unwind, sync::Mutex};

// `tools/kernel-test-host` defines the symbol. The kernel cannot name that crate (#1021), and links it
// as it links the execution host itself.
unsafe extern "Rust" {
  safe fn fraktor_kernel_test_host_innermost_catch() -> usize;
}

/// What the values of one walk have shown.
#[derive(Default)]
struct Watch {
  alive: AtomicUsize,
  met: AtomicUsize,
  /// The catches that a panic ends. What drops right in one of them drops while that panic unwinds.
  ending: Mutex<BTreeSet<usize>>,
  walk_is_over: AtomicBool,
}

/// Makes the values of one walk.
#[derive(Clone, Default)]
pub(crate) struct Values(Arc<Watch>);

impl Values {
  /// A value of the user.
  pub(crate) fn brittle(&self, number: u8) -> Brittle {
    self.0.alive.fetch_add(1, AtomicOrdering::SeqCst);
    Brittle { number, is_probe: false, watch: Arc::clone(&self.0) }
  }

  /// A value that only looks for an equal one. Its own drop is quiet, and its clones are brittle.
  pub(crate) fn probe(&self, number: u8) -> Brittle {
    Brittle { number, is_probe: true, watch: Arc::clone(&self.0) }
  }

  /// How many brittle values there are.
  pub(crate) fn alive(&self) -> usize {
    self.0.alive.load(AtomicOrdering::SeqCst)
  }

  /// How many drops have started while a panic unwound, with no catch between the two.
  pub(crate) fn met(&self) -> usize {
    self.0.met.load(AtomicOrdering::SeqCst)
  }

  /// Lets every value that is left go without a panic.
  pub(crate) fn end_the_walk(&self) {
    self.0.walk_is_over.store(true, AtomicOrdering::SeqCst);
  }

  /// Panics with `payload`, unless a panic unwinds here already. That one goes on, and the meeting
  /// is noted: a second panic would end the process, and with it the replay.
  fn panic_with(&self, payload: Box<dyn Any + Send>) {
    let is_first =
      self.0.ending.lock().expect("no panic leaves the lock").insert(fraktor_kernel_test_host_innermost_catch());
    if is_first {
      // A panic without the hook, which would print thousands of them.
      resume_unwind(payload);
    }
    self.0.met.fetch_add(1, AtomicOrdering::SeqCst);
  }

  /// Panics as the owner of the collection.
  pub(crate) fn owner_panics(&self) {
    self.panic_with(Box::new(OwnPanic));
  }
}

/// A panic of the owner, which no drop may hide.
pub(crate) struct OwnPanic;

/// A value of the user whose drop panics, also below a catch while another panic unwinds.
pub(crate) struct Brittle {
  number: u8,
  is_probe: bool,
  watch: Arc<Watch>,
}

impl Brittle {
  /// The number of a value that the caller looks at.
  pub(crate) const fn number(&self) -> u8 {
    self.number
  }

  /// Ends a value that belongs to the caller, without a panic.
  pub(crate) fn into_number(mut self) -> u8 {
    if !self.is_probe {
      self.is_probe = true;
      self.watch.alive.fetch_sub(1, AtomicOrdering::SeqCst);
    }
    self.number
  }
}

impl Clone for Brittle {
  fn clone(&self) -> Self {
    Values(Arc::clone(&self.watch)).brittle(self.number)
  }
}

impl Drop for Brittle {
  fn drop(&mut self) {
    if self.is_probe || self.watch.walk_is_over.load(AtomicOrdering::SeqCst) {
      return;
    }
    self.watch.alive.fetch_sub(1, AtomicOrdering::SeqCst);
    Values(Arc::clone(&self.watch)).panic_with(Box::new(self.number));
  }
}

impl fmt::Debug for Brittle {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", self.number)
  }
}

impl PartialEq for Brittle {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Brittle {}

impl PartialOrd for Brittle {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Brittle {
  fn cmp(&self, other: &Self) -> Ordering {
    self.number.cmp(&other.number)
  }
}
