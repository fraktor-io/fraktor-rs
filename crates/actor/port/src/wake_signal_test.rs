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

//! Unit tests for the wait of a signal that cannot block.

use alloc::string::ToString;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use crate::timed_wait::CannotBlock;

use super::WakeSignal;

#[derive(Default)]
struct HandDriven(AtomicBool);

impl WakeSignal for HandDriven {
  fn notify(&self) {
    self.0.store(true, Ordering::Relaxed);
  }

  fn wait(&self, _max: Duration) -> bool {
    self.0.swap(false, Ordering::Relaxed)
  }
}

#[test]
fn a_signal_without_a_timed_wait_refuses_it_and_stays_raised() {
  let signal = HandDriven::default();
  signal.notify();

  assert_eq!(signal.wait_timeout(Duration::MAX), Err(CannotBlock));
  assert!(signal.wait(Duration::ZERO), "the refused wait takes nothing");
  assert_eq!(CannotBlock.to_string(), "this execution context cannot block until a signal is raised");
}
