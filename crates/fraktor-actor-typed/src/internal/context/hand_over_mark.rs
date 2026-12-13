// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The mark of a hand-over in progress on a piped future's poller.

use core::sync::atomic::{AtomicUsize, Ordering};

/// Marks a hand-over in progress on a poller while it lives, and unmarks it
/// when dropped, a schedule that panics included.
pub(crate) struct HandOverMark<'a> {
  handing: &'a AtomicUsize,
}

impl<'a> HandOverMark<'a> {
  /// Marks a hand-over in progress on `handing`.
  pub(crate) fn new(handing: &'a AtomicUsize) -> Self {
    handing.fetch_add(1, Ordering::SeqCst);
    Self { handing }
  }
}

impl Drop for HandOverMark<'_> {
  fn drop(&mut self) {
    self.handing.fetch_sub(1, Ordering::SeqCst);
  }
}
