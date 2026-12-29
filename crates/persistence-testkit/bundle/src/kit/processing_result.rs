// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Outcome returned by a [`ProcessingPolicy`](super::ProcessingPolicy)
//! (`ProcessingPolicy.scala:140-211`).

use super::TestKitError;

/// Emulated outcome of a journal or snapshot store operation (`ProcessingPolicy.scala:140-211`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProcessingResult {
  /// Allows the storage operation to succeed (`ProcessingSuccess`).
  Success,
  /// Rejects the operation at the journal layer without failing the whole batch (`Reject`).
  Reject(TestKitError),
  /// Fails the operation with a storage error (`StorageFailure`).
  StorageFailure(TestKitError),
}
