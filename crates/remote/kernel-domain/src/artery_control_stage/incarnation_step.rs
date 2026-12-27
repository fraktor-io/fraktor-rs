// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Incarnation seen by a push (SystemMessageDelivery.scala:246-254).

/// What a new system message does with the incarnation that the stage saw last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncarnationStep {
  /// The peer is the one that the numbering belongs to.
  Keep,
  /// Nothing is numbered yet, so the numbering starts for the current peer.
  Adopt,
  /// The numbering belongs to an earlier peer and starts over.
  Clear,
}
