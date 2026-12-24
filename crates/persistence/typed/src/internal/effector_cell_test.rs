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

use alloc::sync::{Arc, Weak};
use core::{
  fmt,
  sync::atomic::{AtomicBool, Ordering},
};

use fraktor_actor_typed::behavior::MessageAdaptionFailure;

use super::*;

/// Records when it is dropped whether the cell is unlocked.
#[derive(Debug)]
struct Failure {
  cell: Weak<EffectorCell<(), ()>>,
  is_unlocked: Arc<AtomicBool>,
}

impl fmt::Display for Failure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a failing adapter")
  }
}

impl Drop for Failure {
  fn drop(&mut self) {
    let cell = self.cell.upgrade().expect("a cell");
    self.is_unlocked.store(cell.state.try_lock().is_some(), Ordering::Relaxed);
  }
}

#[test]
fn should_drop_the_signals_of_an_aggregate_that_ends_without_the_lock() {
  let (cell, is_unlocked) = (Arc::new(EffectorCell::new(1)), Arc::new(AtomicBool::new(false)));
  let failure = ActorError::custom(Failure { cell: Arc::downgrade(&cell), is_unlocked: is_unlocked.clone() });
  cell.wait(Signal::MessageAdaptionFailure(MessageAdaptionFailure::new(failure)));
  assert!(cell.take_waiting().is_empty());
  assert!(is_unlocked.load(Ordering::Relaxed));
}
