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

//! The counter of an executor that belongs to no actor system.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor_port::thread::ThreadNumbers;

/// Counts the threads of one executor.
pub(crate) struct OwnThreadNumbers {
  /// The last number given.
  last: AtomicUsize,
}

impl OwnThreadNumbers {
  /// Returns a counter that has given no number yet.
  pub(crate) fn shared() -> Arc<dyn ThreadNumbers> {
    Arc::new(Self { last: AtomicUsize::new(0) })
  }
}

impl ThreadNumbers for OwnThreadNumbers {
  fn next_number(&self) -> usize {
    self.last.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
  }
}
