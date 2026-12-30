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

//! The check that a message can be written and read back.

use alloc::{format, string::String, vec::Vec};
use core::any::TypeId;

use fraktor_actor_domain::serialization::VerificationVerdict;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

use crate::kernel::{
  executor::SharedTables,
  message::{Message, MessageCast},
  pattern::StatusReply,
  serialization::{
    SerializableType, Serialization, SerializationError, SerializationErrorKind, SerializationSettings, Serializers,
  },
};

use super::{LibraryMessages, SerializationCheckFailed};

/// The check of a system that verifies its messages.
///
/// Mirrors `serializeAndDeserialize` and `serializeAndDeserializePayload`
/// (`actor/dungeon/Dispatch.scala:181-224`). A system that does not verify has
/// none.
pub(crate) struct SerializationCheck {
  prefixes: Vec<String>,
}

impl SerializationCheck {
  /// The check that `settings` asks for.
  pub(crate) fn from_settings(settings: Option<&SerializationSettings>) -> Option<Self> {
    let settings = settings.filter(|settings| settings.serialize_messages())?;
    Some(Self { prefixes: settings.no_verification_prefixes().to_vec() })
  }

  /// Returns whether `payload` is delivered as it is, whatever the
  /// serialization extension knows about it.
  pub(crate) fn exempts(&self, payload: &Message) -> bool {
    self.passes(LibraryMessages::includes(payload), Self::message_name(payload))
  }

  fn message_name(payload: &Message) -> &'static str {
    if payload.transport().is_some() {
      payload.unwrapped_type_name()
    } else {
      payload.payload_type_name()
    }
  }

  fn passes(&self, marked: bool, name: &str) -> bool {
    VerificationVerdict::of_message(marked, self.has_exempt_prefix(name)) == VerificationVerdict::AsItIs
  }

  fn has_exempt_prefix(&self, name: &str) -> bool {
    self.prefixes.iter().any(|prefix| name.starts_with(prefix.as_str()))
  }

  /// Returns the message to deliver for `payload`: itself when its type is
  /// exempt, or else what `serialization` reads back.
  ///
  /// `payload` keeps its value, so a check for another receiver finds it, however this one ends.
  /// Without a `catcher` a serializer that panics unwinds to the sender.
  pub(crate) fn verify(
    &self,
    serialization: &Serialization,
    payload: &Message,
    catcher: Option<&dyn FailureCatcher>,
  ) -> Result<Message, SerializationCheckFailed> {
    let as_it_is = || payload.clone();
    let Some(transport) = payload.transport() else {
      return Ok(self.read_back(serialization, payload, catcher)?.unwrap_or_else(as_it_is));
    };
    let id = payload.marker_type_id();
    let types = serialization.types();
    let registered = types.by_type_id(id);
    if registered.is_some_and(|ty| types.needs_no_verification(ty)) {
      return Ok(as_it_is());
    }
    let name = registered.map_or_else(|| Self::message_name(payload), SerializableType::name);
    let failure = |message, cause| SerializationCheckFailed::new(message, String::from(name), cause);
    let Some(cast) = types.message_cast(id) else {
      if name.starts_with(SerializationSettings::LIBRARY_PREFIX) {
        return Ok(as_it_is());
      }
      return Err(failure(as_it_is(), Serialization::unbound(name)));
    };
    let original = transport.share(cast).ok_or_else(|| failure(as_it_is(), Serialization::unbound(name)))?;
    if self.exempts(&original) {
      return Ok(as_it_is());
    }
    match self.read_back(serialization, &original, catcher)? {
      | Some(copy) => {
        // A protocol of Message receives the handle itself, whatever payload it contains.
        let decoded = copy.payload_type_id();
        let cast = if decoded == id || id == TypeId::of::<Message>() {
          cast
        } else {
          types.message_cast(decoded).unwrap_or_else(|| MessageCast::erased(copy.payload_type_name()))
        };
        transport.rewrap(copy, cast).map_err(|cause| failure(original, cause))
      },
      | None => Ok(as_it_is()),
    }
  }

  /// Returns what `serialization` reads back for `payload`, or `None` when it arrives as it is.
  fn read_back(
    &self,
    serialization: &Serialization,
    payload: &Message,
    catcher: Option<&dyn FailureCatcher>,
  ) -> Result<Option<Message>, SerializationCheckFailed> {
    let types = serialization.types();
    let registered = types.for_message(payload);
    if registered.is_some_and(|ty| self.passes(types.needs_no_verification(ty), ty.name())) {
      return Ok(None);
    }
    let result = match catcher {
      | Some(catcher) => Self::caught(catcher, || Self::round_trip(serialization, payload)),
      | None => Self::round_trip(serialization, payload),
    };
    result.map_err(|cause| {
      let name = registered.map_or_else(|| payload.payload_type_name(), SerializableType::name);
      SerializationCheckFailed::new(payload.clone(), String::from(name), cause)
    })
  }

  /// The failure of a check whose serialization extension did not start.
  pub(crate) fn without_extension(payload: &Message, reason: &str) -> SerializationCheckFailed {
    let cause = SerializationError::new(SerializationErrorKind::IllegalState, reason);
    SerializationCheckFailed::new(payload.clone(), String::from(Self::message_name(payload)), cause)
  }

  fn round_trip(serialization: &Serialization, payload: &Message) -> Result<Option<Message>, SerializationError> {
    let serializer = match serialization.find_serializer_for(payload) {
      | Ok(serializer) => serializer,
      // A type of the library without a name stands for a class of Pekko, which has the disabled
      // Java serializer and gives no warning.
      | Err(error) if !payload.payload_type_name().starts_with(SerializationSettings::LIBRARY_PREFIX) => {
        return Err(error)
      },
      | Err(_) => return Ok(None),
    };
    let types = serialization.types();
    if types
      .for_message(payload)
      .is_some_and(|ty| serialization.lookup.verification(types, ty, &*serializer) == VerificationVerdict::AsItIs)
    {
      return Ok(None);
    }
    let bytes = serializer.to_binary(payload)?;
    let manifest = Serializers::manifest_for(&*serializer, payload, types)?;
    let copy = serialization.deserialize(&bytes, serializer.identifier(), &manifest)?;
    Ok(Some(StatusReply::retyped(payload.payload_type_id(), copy)))
  }

  // `NonFatal` of Pekko: a panic of a serializer fails the check too.
  fn caught(
    catcher: &dyn FailureCatcher,
    round_trip: impl Fn() -> Result<Option<Message>, SerializationError>,
  ) -> Result<Option<Message>, SerializationError> {
    let mut result = None;
    let outcome = catcher.run(&mut || result = Some(round_trip()));
    match (outcome, result) {
      | (RunOutcome::Completed, Some(result)) => result,
      | (RunOutcome::Completed, None) => {
        Err(SerializationError::new(SerializationErrorKind::Other, "the serializer did not run"))
      },
      | (RunOutcome::Failed { message, cause_type, payload }, _) => {
        if let Some(payload) = payload {
          SharedTables::drop_caught(payload, catcher);
        }
        Err(SerializationError::new(
          SerializationErrorKind::Other,
          format!("{cause_type}: {}", message.unwrap_or_default()),
        ))
      },
    }
  }
}
