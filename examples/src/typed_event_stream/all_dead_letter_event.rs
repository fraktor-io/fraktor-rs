// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Command protocol for [`all_dead_letter_listener`](super::all_dead_letter_listener).

use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_typed_kernel::eventstream::{DeadLetter, Dropped, UnhandledMessage};

/// Events handled by the typed `AllDeadLetterListener` subscribed to `AllDeadLetters`.
#[derive(Clone)]
pub enum AllDeadLetterEvent {
  /// A regular undelivered message (`DeadLetter`).
  DeadLetter(DeadLetter),
  /// A message discarded before delivery (`Dropped`).
  Dropped(Dropped),
  /// A dead letter marked with `DeadLetterSuppression` (`SuppressedDeadLetter`).
  SuppressedDeadLetter(SuppressedDeadLetter),
  /// A message left unhandled by its recipient (`UnhandledMessage`).
  UnhandledMessage(UnhandledMessage),
}
