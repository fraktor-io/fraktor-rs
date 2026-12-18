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

//! A read-only view of an ordered `mapAsync` stage (`MapAsync.Logic.toString`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_stream_kernel_domain::async_slots::HeadSlot;

use crate::kernel::sync::{Arc, LockCell};

type SlotsView = Arc<dyn Fn() -> Vec<HeadSlot> + Send + Sync>;

/// What a `mapAsync` stage holds: one entry per buffered element, oldest first.
///
/// It reads the running stage when asked; a stage that stopped holds nothing.
#[derive(Clone)]
pub struct MapAsyncStatus {
  view: Arc<LockCell<Option<SlotsView>>>,
}

impl MapAsyncStatus {
  pub(crate) fn new() -> Self {
    Self { view: Arc::new(LockCell::new(None)) }
  }

  pub(crate) fn attach(&self, view: impl Fn() -> Vec<HeadSlot> + Send + Sync + 'static) {
    let view: SlotsView = Arc::from(Box::new(view) as Box<dyn Fn() -> Vec<HeadSlot> + Send + Sync>);
    let previous = self.view.with(|current| current.replace(view));
    drop(previous);
  }

  /// Returns the state of each buffered element, oldest first.
  #[must_use]
  pub fn slots(&self) -> Vec<HeadSlot> {
    let view = self.view.with(|current| current.clone());
    view.map_or_else(Vec::new, |view| view())
  }

  /// Returns the number of buffered elements (`buffer.used`).
  #[must_use]
  pub fn held(&self) -> usize {
    self.slots().len()
  }
}
