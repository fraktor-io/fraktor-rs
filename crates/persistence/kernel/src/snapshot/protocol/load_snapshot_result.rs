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

//! Reply to a successful [`super::LoadSnapshot`].

use super::SelectedSnapshot;

/// Response message to a [`super::LoadSnapshot`] (`SnapshotProtocol.scala:276`).
#[derive(Clone)]
pub struct LoadSnapshotResult {
  /// Loaded snapshot, if any matched the criteria.
  pub snapshot: Option<SelectedSnapshot>,
  /// Inclusive upper sequence-number bound carried from the request.
  pub to_sequence_nr: u64,
}
