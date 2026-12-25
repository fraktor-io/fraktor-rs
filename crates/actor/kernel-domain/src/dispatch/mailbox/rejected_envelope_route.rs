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

//! Pure routing decision table for rejected and undeliverable user envelopes.

use super::{EnvelopePayloadClass, MailboxStatusWord};

/// The routing decision for a user envelope rejected by a full or closed mailbox.
///
/// Translates the pure routing rules of
/// `crates/actor/bundle/specs/interface/mailbox_dead_letter_routing_contract.qnt` and
/// `DeadLettersShared::route_undeliverable`:
/// - `DeadLetter` payloads are dropped to break dead-letter cycles.
/// - `SuppressedDeadLetter` payloads are wrapped once in a plain `DeadLetter`.
/// - `Identify` payloads are answered with `ActorIdentity(_, None)`.
/// - `Suppressed` payloads (`DeadLetterSuppression`) are published inline on
///   the sender's thread as `SuppressedDeadLetter`.
/// - `Plain` payloads are published inline on the sender's thread as `DeadLetter`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum RejectedEnvelopeRoute {
  /// Drop the envelope without publishing (cycle breaker for `DeadLetter`).
  Drop,
  /// Wrap a failed `SuppressedDeadLetter` once in a plain `DeadLetter`.
  WrapInPlainDeadLetter,
  /// Answer `Identify` with `ActorIdentity(_, None)` from `deadLetters`.
  ReplyEmptyIdentity,
  /// Publish inline on the sender's thread as `SuppressedDeadLetter`.
  PublishSuppressedDeadLetter,
  /// Publish inline on the sender's thread as plain `DeadLetter`.
  PublishPlainDeadLetter,
}

impl RejectedEnvelopeRoute {
  /// Decides how an undeliverable envelope with `payload` is routed.
  #[must_use]
  pub const fn decide(payload: EnvelopePayloadClass) -> Self {
    match payload {
      | EnvelopePayloadClass::DeadLetter => Self::Drop,
      | EnvelopePayloadClass::SuppressedDeadLetter => Self::WrapInPlainDeadLetter,
      | EnvelopePayloadClass::Identify => Self::ReplyEmptyIdentity,
      | EnvelopePayloadClass::Suppressed => Self::PublishSuppressedDeadLetter,
      | EnvelopePayloadClass::Plain => Self::PublishPlainDeadLetter,
    }
  }

  /// Decides whether an enqueue attempt against a mailbox with `status` and
  /// `queue_full` is accepted (`None`) or rejected inline on the sender's
  /// thread (`Some(route)`).
  #[must_use]
  pub const fn decide_enqueue(
    status: MailboxStatusWord,
    queue_full: bool,
    payload: EnvelopePayloadClass,
  ) -> Option<Self> {
    if status.is_closed() || queue_full {
      Some(Self::decide(payload))
    } else {
      None
    }
  }
}
