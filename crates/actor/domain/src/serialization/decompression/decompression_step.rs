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

//! What follows a chunk of decompressed bytes (`Decompression.scala:69-75`).

use super::DecompressionBudget;

/// Whether the reader keeps a chunk and asks for the next one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecompressionStep {
  /// The chunk fits. The budget counts it.
  Continue(DecompressionBudget),
  /// The payload expands to more than the maximum. Nothing more is read.
  Exceeded,
}
