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

//! The identity of one executor, recorded on the function references it creates.

use core::num::NonZeroU32;

use portable_atomic::{AtomicU32, Ordering};

static NEXT_EXECUTOR_ID: AtomicU32 = AtomicU32::new(1);

/// Names the executor that created a function reference, so the reference
/// still identifies its creator after it stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ExecutorId(NonZeroU32);

impl ExecutorId {
  /// Allocates the identifier of a new executor.
  pub(crate) fn next() -> Self {
    loop {
      let id = NEXT_EXECUTOR_ID.fetch_add(1, Ordering::Relaxed);
      if let Some(id) = NonZeroU32::new(id) {
        return Self(id);
      }
    }
  }
}
