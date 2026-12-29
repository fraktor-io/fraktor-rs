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

//! How a balancing dispatcher reads its mailbox setting.

/// The next step before the balancing dispatcher checks queue compatibility.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum PoolMailboxDecision<'a> {
  /// Select the queue by the dispatcher's mailbox requirement.
  DefaultQueue,
  /// Look up this mailbox name.
  Named(&'a str),
  /// The setting cannot supply a string.
  WrongType,
  /// A substitution still needs resolution.
  NotResolved,
}
