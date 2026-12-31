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

use alloc::sync::Arc;
use core::sync::atomic::{AtomicUsize, Ordering};

use super::UserValue;

struct Frail(Arc<AtomicUsize>);

impl Drop for Frail {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    panic!("the drop of a value panics (expected)");
  }
}

#[test]
fn lends_the_value() {
  let double = UserValue::new(|value: u32| value * 2);
  assert_eq!(double(21), 42);
}

/// Without the wrapper the second panic aborts the test process.
#[test]
fn neighbours_drop_one_after_the_other() {
  let drops = Arc::new(AtomicUsize::new(0));
  let neighbours = (UserValue::new(Frail(drops.clone())), UserValue::new(Frail(drops.clone())));
  drop(neighbours);
  assert_eq!(drops.load(Ordering::Relaxed), 2);
}
