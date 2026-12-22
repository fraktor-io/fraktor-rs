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

//! The part of an ask's failure that names the question and who asked it.

use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;

/// The sentence an ask's failure ends with: the type of the question, and the
/// sender the ask was made from, when it names one.
///
/// Mirrors `AskableActorRef.messagePartOfException` and the timeout of
/// `PromiseActorRef.apply` (`AskSupport.scala` L290-294, L730-731): an ask
/// from `ActorRef.noSender` writes `Message of type [T].`, and an ask from a
/// sender writes `Message of type [T] was sent by [<sender>].`.
#[derive(Clone, Copy)]
pub(crate) struct AskMessagePart<'a> {
  message_type: &'a str,
  sender: Option<&'a ActorRef>,
}

impl<'a> AskMessagePart<'a> {
  /// The part for a question of type `message_type` asked from `sender`,
  /// `None` for no sender.
  pub(crate) const fn new(message_type: &'a str, sender: Option<&'a ActorRef>) -> Self {
    Self { message_type, sender }
  }
}

impl fmt::Display for AskMessagePart<'_> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Message of type [{}]", self.message_type)?;
    if let Some(sender) = self.sender {
      write!(formatter, " was sent by [{sender}]")?;
    }
    formatter.write_str(".")
  }
}
