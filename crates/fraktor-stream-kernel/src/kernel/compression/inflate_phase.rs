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

//! The steps of the gzip and deflate decoders (`GzipDecompressor.scala:44-73`,
//! `DeflateDecompressorBase.scala:42-62`).

/// Where an inflating decoder is in its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InflatePhase {
  /// Reading a gzip member header (`ReadHeaders`).
  ReadHeaders,
  /// Inflating deflate data (`inflating`).
  Inflating,
  /// Reading a gzip member trailer (`ReadTrailer`).
  ReadTrailer,
}
