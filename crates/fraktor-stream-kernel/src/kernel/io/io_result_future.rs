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

//! The materialized `Future[IOResult]` of the file and stream converter stages.

use crate::kernel::{
  error::StreamError,
  io::IoResult,
  sync::{Arc, LockCell},
};

type IoResultSlot = Option<Result<IoResult, StreamError>>;

/// A write-once cell completed by an IO stage with its [`IoResult`] or a failure.
#[derive(Clone)]
pub struct IoResultFuture {
  slot: Arc<LockCell<IoResultSlot>>,
}

impl Default for IoResultFuture {
  fn default() -> Self {
    Self::new()
  }
}

impl IoResultFuture {
  /// An uncompleted future.
  #[must_use]
  pub fn new() -> Self {
    Self { slot: Arc::new(LockCell::new(None)) }
  }

  /// Returns the outcome once completed (`Future.value`).
  #[must_use]
  pub fn value(&self) -> Option<Result<IoResult, StreamError>> {
    self.slot.with(|slot| slot.clone())
  }

  /// Returns `true` once completed.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.slot.with(|slot| slot.is_some())
  }

  /// Completes with `outcome` unless already completed (`Promise.tryComplete`); returns whether
  /// this call completed it.
  pub(crate) fn try_complete(&self, outcome: Result<IoResult, StreamError>) -> bool {
    let rejected = self.slot.with(|slot| if slot.is_some() { Some(outcome) } else { slot.replace(outcome) });
    rejected.is_none()
  }
}
