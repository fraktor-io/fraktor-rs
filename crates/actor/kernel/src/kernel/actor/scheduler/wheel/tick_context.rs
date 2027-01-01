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

//! The thread that the scheduler's own ticks run on.

use portable_atomic::{AtomicUsize, Ordering};

use crate::kernel::execution_host::effective_context_id;

/// The value that names no execution context.
const NO_CONTEXT: usize = usize::MAX;

/// The execution context of the scheduler's own thread while it is in a tick.
pub(crate) struct TickContext(AtomicUsize);

impl TickContext {
  /// Creates the context of a thread that is in no tick.
  pub(crate) const fn new() -> Self {
    Self(AtomicUsize::new(NO_CONTEXT))
  }

  /// Returns the value that names the context of the caller. A platform that
  /// cannot tell its threads apart has one value for all of them.
  pub(crate) fn of_caller() -> usize {
    effective_context_id(None).unwrap_or(NO_CONTEXT)
  }

  /// Notes that the caller begins a tick.
  pub(crate) fn enter(&self) {
    self.0.store(Self::of_caller(), Ordering::Release);
  }

  /// Notes that the tick has ended.
  pub(crate) fn leave(&self) {
    self.0.store(NO_CONTEXT, Ordering::Release);
  }

  /// Returns whether the caller is the thread in the tick. A platform that
  /// cannot tell its threads apart answers `false`.
  pub(crate) fn is_here(&self) -> bool {
    let ticking = self.0.load(Ordering::Acquire);
    ticking != NO_CONTEXT && effective_context_id(None) == Some(ticking)
  }
}
