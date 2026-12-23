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

//! Policy controlling how [`crate::replay::ReplayFilter`] handles overlapping writers and
//! sequence numbers that go back.

/// Policy for handling invalid records detected during event replay: records of a writer that a
/// newer one has replaced, and sequence numbers that go back within one writer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReplayFilterMode {
  /// Discard invalid records, count a warning for each, and continue recovery (Pekko default).
  #[default]
  RepairByDiscardOld,
  /// Clear the filter buffer and fail recovery at the first invalid record.
  Fail,
  /// Count a warning for each invalid record and emit all records unchanged.
  Warn,
  /// Disable filtering completely.
  Off,
}
