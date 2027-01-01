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

//! Classification of an undeliverable user envelope's payload.

/// The payload category of an undeliverable or rejected user envelope.
///
/// Mirrors the dispatch cases of `DeadLettersShared::route_undeliverable` and
/// `crates/actor/kernel/specs/interface/mailbox_dead_letter_routing_contract.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum EnvelopePayloadClass {
  /// A `DeadLetter` payload (dropped by a closed mailbox, published by a full one).
  DeadLetter,
  /// A `SuppressedDeadLetter` payload (wrapped once in a plain `DeadLetter`).
  SuppressedDeadLetter,
  /// An `Identify` control request (answered with `ActorIdentity(_, None)`).
  Identify,
  /// An ordinary payload marked with `DeadLetterSuppression`.
  Suppressed,
  /// An ordinary payload without `DeadLetterSuppression`.
  Plain,
}
