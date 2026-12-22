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

//! State shared by the in and out handlers of one operator.

use alloc::format;

use super::shared_core_guard::SharedCoreGuard;
use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

/// Hands the operator state to one handler call at a time.
///
/// The state is taken out of the lock before the call and put back after it, so user functions
/// never run while the lock is held.
pub(crate) struct SharedCore<C> {
  cell: Arc<LockCell<Option<C>>>,
  label: &'static str,
}

impl<C: Send> SharedCore<C> {
  /// Shares `core`, naming it `label` in the re-entry failure.
  pub(crate) fn new(core: C, label: &'static str) -> Self {
    Self { cell: Arc::new(LockCell::new(Some(core))), label }
  }

  /// Runs `call` on the state outside the lock.
  pub(crate) fn run<R>(&self, call: impl FnOnce(&mut C) -> Result<R, StreamError>) -> Result<R, StreamError> {
    let Some(core) = self.cell.with(Option::take) else {
      return Err(StreamError::from_message(format!("{} state is re-entered", self.label)));
    };
    let mut borrowed = SharedCoreGuard::new(&self.cell, core);
    call(borrowed.core_mut())
  }
}

impl<C> Clone for SharedCore<C> {
  fn clone(&self) -> Self {
    Self { cell: self.cell.clone(), label: self.label }
  }
}
