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

//! The check of a message that a system with `serialize-messages` sends.

use alloc::string::ToString;

use crate::kernel::{
  actor::{
    actor_ref::{ActorRef, Endpoint},
    dead_letter::DeadLetter,
    extension::{ExtensionEntry, ExtensionError, ExtensionKey, ExtensionRegistrationMode},
  },
  dispatch::mailbox::Mailbox,
  message::{Envelope, Message},
  serialization::{
    verification::{SerializationCheck, SerializationCheckFailed},
    Serialization, SerializationExtension,
  },
  sync::Arc,
  user_value::UserValue,
};

use super::{ActorCell, SharedTables};

impl SharedTables {
  /// Returns whether the mailboxes of this system verify what is sent to them.
  pub(super) const fn verifies_sends(&self) -> bool {
    self.serialization_check.is_some()
  }

  /// Returns what to deliver for `message`: itself when its type is exempt, or
  /// else the copy that its serializer reads back.
  ///
  /// A `DeadLetter` is opened first and closed again around the copy, as in
  /// Pekko (`actor/dungeon/Dispatch.scala:181-207`). What is sent before the
  /// serialization extension of the system exists, or while a serializer factory
  /// creates it, is delivered as it is. No lock is held.
  ///
  /// Nobody takes `message` once its copy is delivered. So a panic of its drop stays inside and is
  /// logged, and the copy still arrives (#4178).
  pub(crate) fn verify_send(self: &Arc<Self>, message: Message) -> Result<Message, SerializationCheckFailed> {
    // The envelope and the serializer of the user run while nobody has taken `message` (#4224).
    let message = UserValue::new(message);
    match self.copy_to_deliver(&message).transpose() {
      | None => Ok(message.into_inner()),
      | Some(copy) => {
        Self::drop_untaken(message.into_inner(), || Some(Arc::clone(self)));
        copy
      },
    }
  }

  /// Returns the copy of `message` that is delivered in its place, or `None` when it is delivered itself.
  fn copy_to_deliver(&self, message: &Message) -> Result<Option<Message>, SerializationCheckFailed> {
    let Some(check) = &self.serialization_check else {
      return Ok(None);
    };
    let letter = message.downcast_ref::<DeadLetter>();
    let payload = letter.map_or(message, DeadLetter::message);
    if check.exempts(payload) {
      return Ok(None);
    }
    let Some(serialization) = self.serialization(payload)? else {
      return Ok(None);
    };
    let copy = check.verify(&serialization, payload, self.failure_catcher())?;
    Ok(Some(match letter {
      | Some(letter) => {
        Message::new(DeadLetter::from_message(copy, letter.sender().clone(), letter.recipient().clone()))
      },
      | None => copy.made_from(message.dead_letter_event()),
    }))
  }

  fn serialization(&self, payload: &Message) -> Result<Option<Arc<Serialization>>, SerializationCheckFailed> {
    self.serialization_extension().map_err(|error| SerializationCheck::without_extension(payload, &error.to_string()))
  }

  /// Returns the serialization extension of this system, or `None` while there is none and while a
  /// serializer factory creates it.
  ///
  /// # Errors
  ///
  /// Returns the failure of its creation, or of the wait for another thread that creates it.
  pub(crate) fn serialization_extension(&self) -> Result<Option<Arc<Serialization>>, ExtensionError> {
    let (Some(extensions), Some(executor)) = (self.extension_registry(), self.self_handle.upgrade()) else {
      return Ok(None);
    };
    let key = ExtensionKey::of(&SerializationExtension);
    match extensions.lookup_or_wait(
      &key,
      extensions.classic_caller(&executor),
      ExtensionRegistrationMode::ClassicDeadline,
      false,
    ) {
      | Ok(Some(ExtensionEntry::Created(extension))) => Ok(extension.downcast::<Serialization>().ok()),
      | Ok(Some(ExtensionEntry::Failed(error))) | Err(error) => Err(error),
      | Ok(Some(ExtensionEntry::Creating { .. }) | None) => Ok(None),
    }
  }
}

impl ActorRef {
  /// Verifies `message` and hands it to `mailbox`, the mailbox of the cell of
  /// this actor, as `sendMessage` does (`actor/dungeon/Dispatch.scala:172-179`).
  #[inline]
  pub(crate) fn send_to_cell(&self, mailbox: &Arc<Mailbox<ActorCell>>, message: Message, sender: Self) {
    let Some(message) = self.verified(mailbox, message) else {
      return;
    };
    match mailbox.push_plainly(Envelope::without_recipient(message, sender)) {
      | Ok(false) => {},
      | Ok(true) => self.catch_send(mailbox, || Mailbox::dispatch_pushed(mailbox)),
      | Err(envelope) => self.send_rejected_plain_envelope(mailbox, envelope),
    }
  }

  /// Completes a send whose plain fast-path push returned `Err(envelope)`. An interceptor of the user
  /// may fail before the queue gets the envelope, which goes while that failure unwinds (#4178).
  pub(crate) fn send_rejected_plain_envelope(&self, mailbox: &Arc<Mailbox<ActorCell>>, envelope: Envelope) {
    let envelope = UserValue::new(envelope);
    self.catch_send(mailbox, || {
      mailbox.observer.dispatch(self);
      match Mailbox::send(mailbox, mailbox.addressed(envelope.into_inner(), self)) {
        | Ok(refusal) => refusal,
        | Err(refused) => {
          mailbox.route_refused_all(refused, self);
          None
        },
      }
    });
  }

  /// Returns what the send of `message` to this actor queues in `mailbox`:
  /// `message` itself, unless the system verifies its messages
  /// (`pekko.actor.serialize-messages`). Then it is the copy that was read back,
  /// or `None` when the message failed the check, which this logs.
  pub(crate) fn verified(&self, mailbox: &Mailbox<ActorCell>, message: Message) -> Option<Message> {
    if mailbox.verifies_sends {
      return self.verify_send(mailbox, message);
    }
    Some(message)
  }

  /// Returns `letter` as the send of it to this actor would queue it, or `None` when it failed the check.
  ///
  /// For a subscriber that is handed a message made from the letter: that message does not show what the
  /// letter is about, which is what the check reads (`actor/dungeon/Dispatch.scala:181-207`).
  pub(crate) fn verified_letter(&self, letter: &Message) -> Option<Message> {
    match self.endpoint() {
      | Endpoint::Mailbox(mailbox) => self.verified(mailbox, letter.clone()),
      | _ => Some(letter.clone()),
    }
  }

  #[cold]
  fn verify_send(&self, mailbox: &Mailbox<ActorCell>, message: Message) -> Option<Message> {
    let message = UserValue::new(message);
    let Some(shared) = mailbox.executor().and_then(|executor| executor.system_tables()) else {
      return Some(message.into_inner());
    };
    let mut verified = None;
    self.catch_send(mailbox, || {
      verified = Some(shared.verify_send(message.into_inner()));
      None
    });
    // Outside the catch, which would report the panic of a log handler as another failed send.
    verified?.map_err(|failure| shared.report_failed_check(self, failure)).ok()
  }
}
