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

//! The settled or pending outcome classification of an ask.

/// The lifecycle outcome of an ask, mirroring `Outcome` in
/// `crates/actor/kernel/specs/interface/ask_pipe_timeout_contract.qnt`.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum AskOutcomeKind {
  /// Neither a reply nor a timeout has settled the ask yet.
  Pending,
  /// A successful reply settled the ask.
  Replied,
  /// A failure reply or a stop settled the ask.
  Failed,
  /// The ask's deadline expired before any reply arrived.
  TimedOut,
}
