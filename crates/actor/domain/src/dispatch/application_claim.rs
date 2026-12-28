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

//! What an application says about a dispatcher that a module may define too.

use super::DispatcherKindTag;

/// What the table of the application says about the kind of one dispatcher.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ApplicationClaim {
  /// No kind: the dispatcher is absent, or only its settings are given.
  Unnamed,
  /// This kind, without an executor.
  Named(DispatcherKindTag),
  /// An executor, with the kind that its registration gave the dispatcher.
  Registered(DispatcherKindTag),
}
