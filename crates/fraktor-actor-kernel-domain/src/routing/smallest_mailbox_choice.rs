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

//! The routee a smallest-mailbox router sends to after its scan.

/// What a smallest-mailbox router sends to after its two passes
/// (`SmallestMailbox.scala:70-75`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SmallestMailboxChoice {
  /// The routee at this index.
  Routee(usize),
  /// A random routee of all of them, as the proposal had already stopped.
  AnyRoutee,
  /// No routee, as the scan saw none.
  NoRoutee,
}
