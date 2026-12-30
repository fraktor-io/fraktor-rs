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

//! Credit left for the current accept turn.

/// Credit left for the current accept turn.
///
/// Distinguishes an explicit non-positive `ResumeAccepting` replacement from normal batch exhaustion in
/// push mode (`TcpListener.scala:109-111,135-152`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub(super) enum TurnCredit {
  /// Remaining credit (`0` refills in push mode, waits in pull mode).
  Remaining(u32),
  /// Explicitly replaced with a non-positive value for the current push accept turn.
  ReplacedZero,
}
