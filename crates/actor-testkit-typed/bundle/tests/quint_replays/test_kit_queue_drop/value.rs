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

//! A value of the user whose drop panics.

use std::sync::{
  atomic::{AtomicBool, Ordering::Relaxed},
  Arc, Mutex,
};

/// The values that were dropped, in this order.
#[derive(Clone, Debug, Default)]
pub(crate) struct Notes(Arc<Mutex<Vec<usize>>>);

impl Notes {
  /// Makes the value `id`.
  pub(crate) fn value(&self, id: usize) -> Value {
    Value { id, notes: self.clone(), armed: AtomicBool::new(true) }
  }

  /// The values that were dropped so far, sorted.
  pub(crate) fn dropped(&self) -> Vec<usize> {
    let mut dropped = self.0.lock().expect("nobody panics under this lock").clone();
    dropped.sort_unstable();
    dropped
  }
}

/// Panics when it is dropped, unless somebody disarmed it.
#[derive(Debug)]
pub(crate) struct Value {
  id: usize,
  notes: Notes,
  armed: AtomicBool,
}

impl Value {
  /// Uses the value, as a closure of the user does that owns it.
  pub(crate) fn look(&self) {
    assert!(self.armed.load(Relaxed));
  }

  pub(crate) const fn id(&self) -> usize {
    self.id
  }

  pub(crate) fn name(&self) -> String {
    format!("value {}", self.id)
  }

  /// Lets the value go without a panic and without a note.
  pub(crate) fn disarm(&self) {
    self.armed.store(false, Relaxed);
  }
}

impl Clone for Value {
  fn clone(&self) -> Self {
    self.notes.value(self.id)
  }
}

impl PartialEq for Value {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
  }
}

impl Drop for Value {
  fn drop(&mut self) {
    if self.armed.load(Relaxed) {
      self.notes.0.lock().expect("nobody panics under this lock").push(self.id);
      panic!("value {} panics as it is dropped", self.id);
    }
  }
}
