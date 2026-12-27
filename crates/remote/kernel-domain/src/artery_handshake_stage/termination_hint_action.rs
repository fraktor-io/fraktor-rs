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

//! Shutdown hints (ArteryTransport.scala:918-937).

/// Work owed to the sender of a shutdown hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminationHintAction {
  /// Acknowledge now and retire this incarnation after the flush deadline.
  ReplyAndScheduleHarmlessQuarantine,
  /// Acknowledge on this lane without starting another deadline.
  ReplyOnly,
  /// Report a hint that cannot be acknowledged.
  LogMissingSender,
}
