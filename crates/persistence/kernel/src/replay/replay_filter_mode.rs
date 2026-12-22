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

//! Policy controlling how [`crate::replay::ReplayFilter`] handles overlapping writers.

/// Policy for handling overlapping or out-of-order writers detected during event replay.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReplayFilterMode {
  /// Discard conflicting events from the older writer and continue recovery (Pekko default).
  #[default]
  RepairByDiscardOld,
  /// Clear the filter buffer and fail recovery at the conflicting record.
  Fail,
  /// Record a warning and emit all events unchanged.
  Warn,
  /// Disable writer filtering completely.
  Off,
}
