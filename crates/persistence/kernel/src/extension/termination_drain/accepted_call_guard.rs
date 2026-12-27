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

//! One admission, shared by the storage calls and continuations that belong to it.
//! Only the last owner releases the plugin, including on cancellation or unwind.

use super::CallDrainTracker;

pub(crate) struct AcceptedCallGuard(pub(super) CallDrainTracker);

impl Drop for AcceptedCallGuard {
  fn drop(&mut self) {
    self.0.finish();
  }
}
