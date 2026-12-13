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

//! Stream inspection entry point (`MaterializerState.scala:38-89`).

use alloc::vec::Vec;

use super::{StreamMaterializer, StreamSnapshot};

/// Inspection entry point for capturing [`StreamSnapshot`]s from a [`StreamMaterializer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaterializerState;

impl MaterializerState {
  /// Captures snapshots of all streams currently registered in `materializer`.
  #[must_use]
  pub fn stream_snapshots(materializer: &StreamMaterializer) -> Vec<StreamSnapshot> {
    materializer.stream_snapshots()
  }
}
