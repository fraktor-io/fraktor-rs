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

//! What a poll of an awaited ask answers (#2449).

/// What a poll of an awaited ask answers, with the waker it lets go of.
///
/// Mirrors `AwaiterStep` in `crates/actor/bundle/specs/interface/ask_await_contract.qnt`.
#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum AwaiterPoll<W> {
  /// The ask has settled and the poll returns its result. The poll's own
  /// waker is not kept and comes back.
  Ready(W),
  /// The ask is pending and keeps the poll's waker. The waker it kept before,
  /// if any, comes back.
  Pending(Option<W>),
}
