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

//! `SystemMessageSerializer` (`SystemMessageSerializer.scala:22-171`, `SystemMessageFormats.proto`).

use alloc::{boxed::Box, format, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem, error::ActorInitializationException},
  dispatch::{Failure, RestartCause, SystemMessage},
  message::Message,
  serialization::{
    DeserializeContext, NullSerializer, SerializableType, SerializationError, SerializationErrorKind, Serializer,
    SerializerId,
  },
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;

use super::{
  actor_ref_format::ActorRefFormat, actor_ref_resolve_caches::ActorRefResolveCaches, payload_support::PayloadSupport,
  wire_fields::WireFields, ThrowableNotSerializableException,
};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Wire serializer of the messages by which actor cells drive each other (`serializer id = 22`).
///
/// Mirrors `org.apache.pekko.remote.serialization.SystemMessageSerializer`. A cause crosses the wire
/// as a [`ThrowableNotSerializableException`] unless it is one of the exceptions that
/// [`MiscMessageSerializer`](super::MiscMessageSerializer) writes.
#[derive(Clone)]
pub struct SystemMessageSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
  default_address: Option<Address>,
  resolve_caches: Option<Arc<ActorRefResolveCaches>>,
}

impl SystemMessageSerializer {
  const CREATE: u64 = 0;
  const DEATH_WATCH_NOTIFICATION: u64 = 9;
  /// Default Pekko wire identifier (`22`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(22);
  const FAILED: u64 = 8;
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.SystemMessageSerializer";
  const RECREATE: u64 = 1;
  const RESUME: u64 = 3;
  const SUPERVISE: u64 = 5;
  const SUSPEND: u64 = 2;
  const TERMINATE: u64 = 4;
  const UNWATCH: u64 = 7;
  const WATCH: u64 = 6;

  /// Creates a serializer that writes local references with `default_address`, the address the
  /// system is reached at, or with the address of the system itself when there is none.
  #[must_use]
  pub const fn new(system: WeakActorSystem, identifier: SerializerId, default_address: Option<Address>) -> Self {
    Self { system, identifier, default_address, resolve_caches: None }
  }

  /// Resolves actor references through `caches`, which belong to the same system and address.
  pub(super) fn with_resolve_caches(mut self, caches: Arc<ActorRefResolveCaches>) -> Self {
    self.resolve_caches = Some(caches);
    self
  }

  fn actor_refs(&self) -> ActorRefFormat<'_> {
    ActorRefFormat::new(&self.system, self.default_address.as_ref(), self.resolve_caches.as_deref())
  }

  fn encode(&self, message: &SystemMessage) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    match message {
      | SystemMessage::Create => writer.varint::<1>(Self::CREATE),
      | SystemMessage::Recreate { cause } => {
        writer.varint::<1>(Self::RECREATE);
        writer.bytes::<3>(&self.encode_cause(Some(cause))?);
      },
      | SystemMessage::Suspend => writer.varint::<1>(Self::SUSPEND),
      | SystemMessage::Resume { cause } => {
        writer.varint::<1>(Self::RESUME);
        writer.bytes::<3>(&self.encode_cause(cause.as_ref())?);
      },
      | SystemMessage::Terminate => writer.varint::<1>(Self::TERMINATE),
      | SystemMessage::Supervise { child, is_async } => {
        let mut data = ProtoWriter::new();
        data.bytes::<1>(&self.actor_refs().encode(child));
        data.varint::<2>(u64::from(*is_async));
        writer.varint::<1>(Self::SUPERVISE);
        writer.bytes::<5>(&data.finish());
      },
      | SystemMessage::Watch { watchee, watcher } => {
        writer.varint::<1>(Self::WATCH);
        writer.bytes::<2>(&self.encode_watch(watchee, watcher));
      },
      | SystemMessage::Unwatch { watchee, watcher } => {
        writer.varint::<1>(Self::UNWATCH);
        writer.bytes::<2>(&self.encode_watch(watchee, watcher));
      },
      | SystemMessage::Failed { failure, uid } => {
        let mut data = ProtoWriter::new();
        data.bytes::<1>(&self.actor_refs().encode(failure.child()));
        data.varint::<2>(i64::from(*uid) as u64);
        writer.varint::<1>(Self::FAILED);
        writer.bytes::<3>(&self.encode_failure(failure)?);
        writer.bytes::<6>(&data.finish());
      },
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        let mut data = ProtoWriter::new();
        data.bytes::<1>(&self.actor_refs().encode(actor));
        data.varint::<2>(u64::from(*existence_confirmed));
        data.varint::<3>(u64::from(*address_terminated));
        writer.varint::<1>(Self::DEATH_WATCH_NOTIFICATION);
        writer.bytes::<7>(&data.finish());
      },
    }
    Ok(writer.finish())
  }

  fn encode_watch(&self, watchee: &ActorRef, watcher: &ActorRef) -> Vec<u8> {
    let mut data = ProtoWriter::new();
    data.bytes::<1>(&self.actor_refs().encode(watchee));
    data.bytes::<2>(&self.actor_refs().encode(watcher));
    data.finish()
  }

  /// Writes the cause of a restart or a resume. A resume without one carries Pekko's `null`.
  fn encode_cause(&self, cause: Option<&RestartCause>) -> Result<Vec<u8>, SerializationError> {
    let message = match cause {
      | None => NullSerializer::null_message(),
      | Some(cause) => {
        let replaced = cause.with_ref(|cause: &ThrowableNotSerializableException| Message::new(cause.clone()));
        let initialization = cause.with_ref(|cause: &ActorInitializationException| Message::new(cause.clone()));
        Self::known(replaced.ok().flatten(), initialization.ok().flatten())
          .unwrap_or_else(|| PayloadSupport::replacement(cause.message().unwrap_or_default(), cause.cause_name()))
      },
    };
    PayloadSupport::new(&self.system).encode(&message)
  }

  fn encode_failure(&self, failure: &Failure) -> Result<Vec<u8>, SerializationError> {
    let replaced = failure.with_cause_ref(|cause: &ThrowableNotSerializableException| Message::new(cause.clone()));
    let initialization = failure.with_cause_ref(|cause: &ActorInitializationException| Message::new(cause.clone()));
    let message = Self::known(replaced.ok().flatten(), initialization.ok().flatten())
      .unwrap_or_else(|| PayloadSupport::replacement(failure.message().unwrap_or_default(), failure.cause_name()));
    PayloadSupport::new(&self.system).encode(&message)
  }

  fn known(replaced: Option<Message>, initialization: Option<Message>) -> Option<Message> {
    replaced.or(initialization)
  }

  fn decode(&self, bytes: &[u8], cx: &mut DeserializeContext<'_>) -> Result<SystemMessage, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("SystemMessage", &payload);
    let cause = payload.nested(3);
    match fields.varint(1, "type")? {
      | Self::CREATE if fields.optional_bytes(3)?.is_some() => {
        Err(fields.invalid("a Create that carries a failure has no counterpart"))
      },
      | Self::CREATE => Ok(SystemMessage::Create),
      | Self::RECREATE => {
        Ok(SystemMessage::Recreate { cause: RestartCause::new(PayloadSupport::decode_error(&cause, cx)?) })
      },
      | Self::SUSPEND => Ok(SystemMessage::Suspend),
      | Self::RESUME => Self::decode_resume(&cause, cx),
      | Self::TERMINATE => Ok(SystemMessage::Terminate),
      | Self::SUPERVISE => {
        let data = payload.nested(5);
        let is_async = WireFields::new("SuperviseData", &data).flag(2, "async")?;
        Ok(SystemMessage::Supervise { child: self.actor_refs().decode(&data.nested(1))?, is_async })
      },
      | Self::WATCH => {
        let (watchee, watcher) = self.decode_watch(&payload)?;
        Ok(SystemMessage::Watch { watchee, watcher })
      },
      | Self::UNWATCH => {
        let (watchee, watcher) = self.decode_watch(&payload)?;
        Ok(SystemMessage::Unwatch { watchee, watcher })
      },
      | Self::FAILED => {
        let data = payload.nested(6);
        let uid = WireFields::new("FailedData", &data).int(2, "uid")?;
        let child = self.actor_refs().decode(&data.nested(1))?;
        let failure = Box::new(Failure::new(child, PayloadSupport::decode_error(&cause, cx)?));
        Ok(SystemMessage::Failed { failure, uid })
      },
      | Self::DEATH_WATCH_NOTIFICATION => {
        let data = payload.nested(7);
        let flags = WireFields::new("DeathWatchNotificationData", &data);
        Ok(SystemMessage::DeathWatchNotification {
          actor: self.actor_refs().decode(&data.nested(1))?,
          existence_confirmed: flags.flag(2, "existenceConfirmed")?,
          address_terminated: flags.flag(3, "addressTerminated")?,
        })
      },
      | other => Err(fields.invalid(&format!("unknown type [{other}]"))),
    }
  }

  fn decode_resume(
    cause: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<SystemMessage, SerializationError> {
    if WireFields::new("Payload", cause).int(2, "serializerId")? == SerializerId::NULL.value() {
      return Ok(SystemMessage::Resume { cause: None });
    }
    Ok(SystemMessage::Resume { cause: Some(RestartCause::new(PayloadSupport::decode_error(cause, cx)?)) })
  }

  fn decode_watch(&self, payload: &ControlPayload<'_>) -> Result<(ActorRef, ActorRef), SerializationError> {
    let data = payload.nested(2);
    Ok((self.actor_refs().decode(&data.nested(1))?, self.actor_refs().decode(&data.nested(2))?))
  }
}

impl Serializer for SystemMessageSerializer {
  fn identifier(&self) -> SerializerId {
    self.identifier
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let Some(system_message) = message.downcast_ref::<SystemMessage>() else {
      return Err(SerializationError::new(
        SerializationErrorKind::ClassCast,
        format!("class [{}] cannot be cast to class [SystemMessage]", message.payload_type_name()),
      ));
    };
    self.encode(system_message)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.decode(bytes, cx).map(Message::new)
  }
}
