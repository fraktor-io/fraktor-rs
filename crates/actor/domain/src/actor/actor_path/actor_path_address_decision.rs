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

//! What becomes of the address of an actor path in a text with a given address.

/// Whether the text of an actor path keeps the address of the path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActorPathAddressDecision {
  /// The path stands as it is (`ActorPath.scala:329-330, 416-418`).
  KeepOwnAddress,
  /// The given address takes the place of the one of the path
  /// (`ActorPath.scala:331, 419-423`).
  ReplaceAddress,
}
