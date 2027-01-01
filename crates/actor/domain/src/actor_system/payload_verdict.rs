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

//! What to do with a value that a step of the termination brings.

/// What the holder of the values does with the one that a step of the termination brings.
///
/// Mirrors what a promise of Pekko keeps: the outcome that completes it, and nothing of a later
/// one (`ActorSystem.scala:1335-1363`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum PayloadVerdict {
  /// Keep it in the place of an earlier one of its kind.
  Keep,
  /// Give it back. What is kept stays as it is.
  HandBack,
}
