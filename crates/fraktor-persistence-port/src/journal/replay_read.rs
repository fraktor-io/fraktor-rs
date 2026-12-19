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

//! Position of one physical page within a replay batch.

/// A bounded request against a stable enumeration of raw journal records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayRead<'a> {
  /// Owner of the records.
  pub persistence_id: &'a str,
  /// Recovery session, unique across actor incarnations.
  pub session_id: u64,
  /// Logical batch within the session. Its identifier and range stay fixed across pages.
  pub batch_id: u64,
  /// Inclusive lower sequence number.
  pub from_sequence_nr: u64,
  /// Inclusive upper sequence number.
  pub to_sequence_nr: u64,
  /// Number of raw rows to skip in this range, counting tombstones and equal sequence numbers.
  pub raw_offset: u64,
  /// Maximum raw row count, including any prefix returned on failure.
  pub max: u64,
}
