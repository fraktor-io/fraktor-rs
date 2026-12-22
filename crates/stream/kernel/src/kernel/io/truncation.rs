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

//! What a parse step does when the stream ends in its middle (`ParseStep.onTruncation`).

use crate::kernel::error::StreamError;

/// The reaction of a byte parser to an upstream that ended inside a step.
#[derive(Debug)]
pub enum Truncation {
  /// The stage completes (`DeflateDecompressor.scala:31-33`).
  Complete,
  /// The stage fails with the error (the default, `ByteStringParser.scala:165`).
  Fail(StreamError),
}
