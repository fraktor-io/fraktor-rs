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

//! How a selection carried a message that a reference without an actor got.

/// Whether a selection carried the message, and whether that selection had
/// spread over several actors.
///
/// Mirrors the cases of `crates/actor/bundle/specs/interface/empty_ref_routing_contract.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SelectionCarriage {
  /// No selection carried the message.
  Direct,
  /// A selection for one actor carried the message.
  Selected,
  /// A selection that spread over several actors carried the message.
  FannedOut,
}
