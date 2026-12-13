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

//! The phases of the inbound decoder stage.

/// Where the decoder stage stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecoderPhase {
  /// No buffer is held.
  Idle,
  /// A pooled buffer is held and not yet decoded.
  Decoding,
  /// Downstream handles the decoded envelope; the stage holds its buffer.
  Publishing,
  /// The stage stopped and released its buffer.
  Stopped,
}
