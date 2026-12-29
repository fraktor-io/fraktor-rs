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

//! What `MergePreferred` does once a preferred element is emitted (`Graph.scala:279-283`).

/// The inputs that may emit after a preferred element was emitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterPreferred {
  /// The preferred input has another element, which goes next (`emitPreferred`).
  EmitPreferred,
  /// No preferred element is left, so every secondary element that waited goes (`emitSecondary`).
  EmitSecondary,
  /// Other preferred elements still wait for the demand of the receiver.
  Wait,
}
