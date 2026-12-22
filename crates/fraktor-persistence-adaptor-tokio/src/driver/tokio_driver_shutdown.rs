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

//! Cooperative asynchronous shutdown handle shared with Tokio drivers and task supervisors.

use std::sync::Arc;

use tokio::sync::watch;

/// Cooperative shutdown signal shared with [`super::TokioDriver`] and supervised tasks.
///
/// Backed by a watch channel so callers awaiting shutdown never miss a prior trigger.
#[derive(Clone)]
pub struct TokioDriverShutdown {
  sender: Arc<watch::Sender<bool>>,
}

impl Default for TokioDriverShutdown {
  fn default() -> Self {
    let (sender, _) = watch::channel(false);
    Self { sender: Arc::new(sender) }
  }
}

impl TokioDriverShutdown {
  /// Creates a new active shutdown handle.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns `true` once [`Self::trigger`] has been called.
  #[must_use]
  pub fn is_triggered(&self) -> bool {
    *self.sender.borrow()
  }

  /// Signals shutdown and wakes all awaiting [`super::TokioDriver`] calls and supervised tasks.
  pub fn trigger(&self) {
    self.sender.send_replace(true);
  }

  pub(crate) async fn wait_triggered(&self) {
    let mut rx = self.sender.subscribe();
    if *rx.borrow_and_update() {
      return;
    }
    drop(rx.wait_for(|triggered| *triggered).await);
  }
}
