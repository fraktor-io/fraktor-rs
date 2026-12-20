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

//! A read-only view of a `mapAsyncUnordered` stage (`MapAsyncUnordered.Logic.toString`).

use alloc::boxed::Box;

use crate::kernel::sync::{Arc, LockCell};

type CountsView = Arc<dyn Fn() -> (usize, usize) + Send + Sync>;

/// What a `mapAsyncUnordered` stage holds: its running futures and its buffered results.
///
/// It reads the running stage when asked; a stage that stopped holds nothing.
#[derive(Clone)]
pub struct MapAsyncUnorderedStatus {
  view: Arc<LockCell<Option<CountsView>>>,
}

impl MapAsyncUnorderedStatus {
  pub(crate) fn new() -> Self {
    Self { view: Arc::new(LockCell::new(None)) }
  }

  pub(crate) fn attach(&self, view: impl Fn() -> (usize, usize) + Send + Sync + 'static) {
    let view: CountsView = Arc::from(Box::new(view) as Box<dyn Fn() -> (usize, usize) + Send + Sync>);
    let previous = self.view.with(|current| current.replace(view));
    drop(previous);
  }

  fn counts(&self) -> (usize, usize) {
    let view = self.view.with(|current| current.clone());
    view.map_or((0, 0), |view| view())
  }

  /// Returns the number of futures that have not completed (`inFlight`).
  #[must_use]
  pub fn in_flight(&self) -> usize {
    self.counts().0
  }

  /// Returns the number of completed results waiting for demand (`buffer.used`).
  #[must_use]
  pub fn buffered(&self) -> usize {
    self.counts().1
  }

  /// Returns the number of elements the stage holds (`todo`).
  #[must_use]
  pub fn held(&self) -> usize {
    let (in_flight, buffered) = self.counts();
    in_flight + buffered
  }
}
