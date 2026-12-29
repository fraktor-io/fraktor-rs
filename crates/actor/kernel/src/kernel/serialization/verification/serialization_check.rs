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

use fraktor_actor_domain::serialization::VerificationVerdict;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

use crate::kernel::{
  executor::SharedTables,
  message::Message,
  serialization::{Serialization, SerializationError, SerializationErrorKind, SerializationSettings, Serializers},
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
  /// Without a `catcher` a serializer that panics unwinds to the sender.
  pub(crate) fn verify(
    &self,
    serialization: &Serialization,
    payload: &Message,
    catcher: Option<&dyn FailureCatcher>,
  ) -> Result<Message, SerializationCheckFailed> {
    let Some(transport) = payload.transport() else {
      return self.verify_payload(serialization, payload, catcher);
    };
    let id = payload.marker_type_id();
    let types = serialization.types();
    let name = Self::message_name(payload);
    let failure = |cause| SerializationCheckFailed::new(payload.clone(), String::from(name), cause);
    if types.by_type_id(id).is_some_and(|ty| types.needs_no_verification(ty)) {
      return Ok(payload.clone());
    }
    let Some(cast) = types.message_cast(id) else {
      if name.starts_with(SerializationSettings::LIBRARY_PREFIX) {
        return Ok(payload.clone());
      }
      return Err(failure(Serialization::unbound(name)));
    };
    let copy = {
      let original = cast(transport).ok_or_else(|| failure(Serialization::unbound(name)))?;
      if self.exempts(&original) {
        original
      } else {
        self.verify_payload(serialization, &original, catcher)?
      }
    };
    transport.rewrap(copy).ok_or_else(|| {
      failure(SerializationError::new(SerializationErrorKind::ClassCast, "cannot deliver the decoded typed message"))
    })
  }

  fn verify_payload(
    &self,
    serialization: &Serialization,
    payload: &Message,
    catcher: Option<&dyn FailureCatcher>,
  ) -> Result<Message, SerializationCheckFailed> {
    let types = serialization.types();
    let registered = types.for_message(payload);
    if registered.is_some_and(|ty| self.passes(types.needs_no_verification(ty), ty.name())) {
      return Ok(payload.clone());
    }
    let result = match catcher {
      | Some(catcher) => Self::caught(catcher, || Self::round_trip(serialization, payload)),
      | None => Self::round_trip(serialization, payload),
    };
    result.map_err(|cause| {
      let name = registered.map_or_else(|| payload.payload_type_name(), |ty| ty.name());
      SerializationCheckFailed::new(payload.clone(), String::from(name), cause)
    })
  }

  /// The failure of a check whose serialization extension did not start.
  pub(crate) fn without_extension(payload: &Message, reason: &str) -> SerializationCheckFailed {
    let cause = SerializationError::new(SerializationErrorKind::IllegalState, reason);
    SerializationCheckFailed::new(payload.clone(), String::from(Self::message_name(payload)), cause)
  }

  fn round_trip(serialization: &Serialization, payload: &Message) -> Result<Message, SerializationError> {
    let serializer = match serialization.find_serializer_for(payload) {
      | Ok(serializer) => serializer,
      // A type of the library without a name stands for a class of Pekko, which has the disabled
      // Java serializer and gives no warning.
      | Err(error) if !payload.payload_type_name().starts_with(SerializationSettings::LIBRARY_PREFIX) => {
        return Err(error)
      },
      | Err(_) => return Ok(payload.clone()),
    };
    let types = serialization.types();
    if types
      .for_message(payload)
      .is_some_and(|ty| serialization.lookup.verification(types, ty, &*serializer) == VerificationVerdict::AsItIs)
    {
      return Ok(payload.clone());
    }
    let bytes = serializer.to_binary(payload)?;
    let manifest = Serializers::manifest_for(&*serializer, payload, types)?;
    serialization.deserialize(&bytes, serializer.identifier(), &manifest)
  }

  // `NonFatal` of Pekko: a panic of a serializer fails the check too.
  fn caught(
    catcher: &dyn FailureCatcher,
    round_trip: impl Fn() -> Result<Message, SerializationError>,
  ) -> Result<Message, SerializationError> {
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
