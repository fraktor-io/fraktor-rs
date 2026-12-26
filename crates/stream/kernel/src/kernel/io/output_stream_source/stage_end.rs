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

//! The stage's end of the permit pool, which wakes a blocked writer however the stage goes away.

use super::PermitPool;
use crate::kernel::sync::Arc;

/// Marks the [`PermitPool`] stopped when dropped, whether `postStop` ran or the stage was dropped
/// without it.
pub(super) struct StageEnd {
  permits: Arc<PermitPool>,
}

impl StageEnd {
  pub(super) const fn new(permits: Arc<PermitPool>) -> Self {
    Self { permits }
  }
}

impl Drop for StageEnd {
  fn drop(&mut self) {
    self.permits.stop();
  }
}
