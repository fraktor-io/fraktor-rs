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

//! Per-materialization completion handle materialized by [`ForeachSink`](super::ForeachSink).

use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

/// Materialized completion outcome of a single sink materialization (`Future[Done]`).
#[derive(Clone)]
pub struct SinkCompletion {
  outcome: Arc<LockCell<Option<Result<(), StreamError>>>>,
}

impl SinkCompletion {
  pub(crate) fn new() -> Self {
    Self { outcome: Arc::new(LockCell::new(None)) }
  }

  pub(crate) fn complete(&self, result: Result<(), StreamError>) {
    self.outcome.with(|slot| {
      if slot.is_none() {
        *slot = Some(result);
      }
    });
  }

  /// Returns the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn value(&self) -> Option<Result<(), StreamError>> {
    self.outcome.with(|slot| slot.clone())
  }

  /// Returns `true` once a terminal outcome has been recorded.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.outcome.with(|slot| slot.is_some())
  }
}
