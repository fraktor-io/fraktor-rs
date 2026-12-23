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

use super::{EmptyReferenceRoute as Route, EnvelopePayloadClass as Payload, SelectionCarriage as Carriage};

/// `EmptyLocalActorRef.!` and `specialHandle` (`ActorRef.scala:656-692`).
#[test]
fn an_empty_reference_answers_publishes_or_ignores() {
  let ordinary = [Payload::Plain, Payload::DeadLetter, Payload::SuppressedDeadLetter];
  for in_dead_letter in [false, true] {
    for carriage in [Carriage::Direct, Carriage::Selected, Carriage::FannedOut] {
      let decide = |payload| Route::decide(in_dead_letter, carriage, payload);
      let case = (in_dead_letter, carriage);

      let answer = if carriage == Carriage::FannedOut { Route::Ignore } else { Route::ReplyEmptyIdentity };
      assert_eq!(decide(Payload::Identify), answer, "{case:?}");
      assert_eq!(decide(Payload::Suppressed), Route::PublishSuppressedDeadLetter, "{case:?}");

      let again = in_dead_letter && carriage == Carriage::Direct;
      let published = if again { Route::Ignore } else { Route::PublishPlainDeadLetter };
      assert_eq!(ordinary.map(decide), [published; 3], "{case:?}");
    }
  }
}
