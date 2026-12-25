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

//! Pure routing decision for a message told to a reference that names no actor.

use super::{EnvelopePayloadClass, SelectionCarriage};

/// What an empty reference does with a message.
///
/// Translates `crates/actor/bundle/specs/interface/empty_ref_routing_contract.qnt`, the model of
/// `EmptyLocalActorRef`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum EmptyReferenceRoute {
  /// Neither answer nor publish.
  Ignore,
  /// Answer `Identify` with `ActorIdentity(_, None)`.
  ReplyEmptyIdentity,
  /// Publish as `SuppressedDeadLetter`.
  PublishSuppressedDeadLetter,
  /// Publish as plain `DeadLetter`.
  PublishPlainDeadLetter,
}

impl EmptyReferenceRoute {
  /// Decides what becomes of a message of the class `payload`.
  ///
  /// `payload` is the class of the innermost message, and `in_dead_letter`
  /// says whether a `DeadLetter` held it, with or without a selection between.
  ///
  /// Pekko's `SuppressedDeadLetter` is no `DeadLetterSuppression` itself
  /// (`ActorRef.scala:582-583`), so it counts as an ordinary message here.
  #[must_use]
  pub const fn decide(in_dead_letter: bool, carriage: SelectionCarriage, payload: EnvelopePayloadClass) -> Self {
    match payload {
      | EnvelopePayloadClass::Identify => match carriage {
        | SelectionCarriage::FannedOut => Self::Ignore,
        | SelectionCarriage::Direct | SelectionCarriage::Selected => Self::ReplyEmptyIdentity,
      },
      | EnvelopePayloadClass::Suppressed => Self::PublishSuppressedDeadLetter,
      | EnvelopePayloadClass::DeadLetter | EnvelopePayloadClass::SuppressedDeadLetter | EnvelopePayloadClass::Plain => {
        match carriage {
          | SelectionCarriage::Direct if in_dead_letter => Self::Ignore,
          | _ => Self::PublishPlainDeadLetter,
        }
      },
    }
  }
}
