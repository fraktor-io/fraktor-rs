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

//! Ends a hub from the outside (`MergeHub.DrainingControl`, `Hub.scala:50-62`).

use crate::kernel::stage::callback::AsyncCallback;

/// Materialized by a [`DrainingMergeHub`](super::DrainingMergeHub).
#[derive(Clone)]
pub struct DrainingControl {
  drain: AsyncCallback<()>,
}

impl DrainingControl {
  pub(super) const fn new(drain: AsyncCallback<()>) -> Self {
    Self { drain }
  }

  /// Lets the hub cancel every new producer, and complete once the connected ones have ended and
  /// everything has been read.
  ///
  /// The hub hears of this some time after the call. It notices the end of a producer only while its
  /// consumer waits for an element. A hub that never had a producer completes at once.
  pub fn drain_and_complete(&self) {
    self.drain.invoke(());
  }
}
