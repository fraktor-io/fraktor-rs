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
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem},
  dispatch::{Failure, RestartCause, SystemMessage},
  message::Message,
  serialization::{
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::wire_codec::SystemMessageTag;

use super::{
  actor_ref_format::ActorRefFormat, actor_ref_resolve_caches::ActorRefResolveCaches, throwable::ThrowableSupport,
  wire_fields::WireFields,
};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Wire serializer of the messages by which actor cells drive each other (`serializer id = 22`).
///
/// Mirrors `org.apache.pekko.remote.serialization.SystemMessageSerializer`. A cause crosses the wire
/// as a [`ThrowableNotSerializableError`](super::ThrowableNotSerializableError) unless the
/// [`ThrowableTypeRegistry`](super::throwable::ThrowableTypeRegistry) knows its type and a serializer is
/// bound to it.
#[derive(Clone)]
pub struct SystemMessageSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
  default_address: Option<Address>,
  resolve_caches: Option<Arc<ActorRefResolveCaches>>,
}

impl SystemMessageSerializer {
  /// Default Pekko wire identifier (`22`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(22);
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.SystemMessageSerializer";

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

  fn throwables(&self) -> ThrowableSupport<'_> {
    ThrowableSupport::new(&self.system)
  }

  fn encode(&self, message: &SystemMessage) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    match message {
      | SystemMessage::Create { failure } => {
        writer.varint::<1>(SystemMessageTag::Create.to_wire());
        if let Some(failure) = failure {
          writer.bytes::<3>(&self.throwables().enclose(failure, None)?);
        }
      },
      | SystemMessage::Recreate { cause } => {
        writer.varint::<1>(SystemMessageTag::Recreate.to_wire());
        writer.bytes::<3>(&self.throwables().enclose_restart(Some(cause))?);
      },
      | SystemMessage::Suspend => writer.varint::<1>(SystemMessageTag::Suspend.to_wire()),
      | SystemMessage::Resume { cause } => {
        writer.varint::<1>(SystemMessageTag::Resume.to_wire());
        writer.bytes::<3>(&self.throwables().enclose_restart(cause.as_ref())?);
      },
      | SystemMessage::Terminate => writer.varint::<1>(SystemMessageTag::Terminate.to_wire()),
      | SystemMessage::Supervise { child, is_async } => {
        writer.varint::<1>(SystemMessageTag::Supervise.to_wire());
        writer.nested::<5>(|data| {
          data.nested::<1>(|path| self.actor_refs().write(child, path));
          data.varint::<2>(u64::from(*is_async));
        });
      },
      | SystemMessage::Watch { watchee, watcher } => {
        writer.varint::<1>(SystemMessageTag::Watch.to_wire());
        writer.nested::<2>(|data| self.write_watch(watchee, watcher, data));
      },
      | SystemMessage::Unwatch { watchee, watcher } => {
        writer.varint::<1>(SystemMessageTag::Unwatch.to_wire());
        writer.nested::<2>(|data| self.write_watch(watchee, watcher, data));
      },
      | SystemMessage::Failed { failure, uid } => {
        writer.varint::<1>(SystemMessageTag::Failed.to_wire());
        writer.bytes::<3>(&self.throwables().enclose_failure(failure)?);
        writer.nested::<6>(|data| {
          data.nested::<1>(|path| self.actor_refs().write(failure.child(), path));
          data.varint::<2>(i64::from(*uid) as u64);
        });
      },
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        writer.varint::<1>(SystemMessageTag::DeathWatchNotification.to_wire());
        writer.nested::<7>(|data| {
          data.nested::<1>(|path| self.actor_refs().write(actor, path));
          data.varint::<2>(u64::from(*existence_confirmed));
          data.varint::<3>(u64::from(*address_terminated));
        });
      },
    }
    Ok(writer.finish())
  }

  fn write_watch(&self, watchee: &ActorRef, watcher: &ActorRef, data: &mut ProtoWriter) {
    data.nested::<1>(|path| self.actor_refs().write(watchee, path));
    data.nested::<2>(|path| self.actor_refs().write(watcher, path));
  }

  fn decode(&self, bytes: &[u8], cx: &mut DeserializeContext<'_>) -> Result<SystemMessage, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("SystemMessage", &payload);
    let cause = payload.nested(3);
    let tag = fields.varint(1, "type")?;
    match SystemMessageTag::from_wire(tag) {
      | Some(SystemMessageTag::Create) => {
        let failure = match fields.optional_bytes(3)? {
          | Some(_) => Some(self.throwables().decode_initialization(&cause, cx)?),
          | None => None,
        };
        Ok(SystemMessage::Create { failure })
      },
      | Some(SystemMessageTag::Recreate) => {
        Ok(SystemMessage::Recreate { cause: RestartCause::new(self.throwables().decode_error(&cause, cx)?) })
      },
      | Some(SystemMessageTag::Suspend) => Ok(SystemMessage::Suspend),
      | Some(SystemMessageTag::Resume) => {
        let cause = self.throwables().decode_optional_error(&cause, cx)?;
        Ok(SystemMessage::Resume { cause: cause.map(RestartCause::new) })
      },
      | Some(SystemMessageTag::Terminate) => Ok(SystemMessage::Terminate),
      | Some(SystemMessageTag::Supervise) => {
        let data = payload.nested(5);
        let is_async = WireFields::new("SuperviseData", &data).flag(2, "async")?;
        Ok(SystemMessage::Supervise { child: self.actor_refs().decode(&data.nested(1))?, is_async })
      },
      | Some(SystemMessageTag::Watch) => {
        let (watchee, watcher) = self.decode_watch(&payload)?;
        Ok(SystemMessage::Watch { watchee, watcher })
      },
      | Some(SystemMessageTag::Unwatch) => {
        let (watchee, watcher) = self.decode_watch(&payload)?;
        Ok(SystemMessage::Unwatch { watchee, watcher })
      },
      | Some(SystemMessageTag::Failed) => {
        let data = payload.nested(6);
        let uid = WireFields::new("FailedData", &data).int(2, "uid")?;
        let child = self.actor_refs().decode(&data.nested(1))?;
        let failure = Box::new(Failure::new(child, self.throwables().decode_error(&cause, cx)?));
        Ok(SystemMessage::Failed { failure, uid })
      },
      | Some(SystemMessageTag::DeathWatchNotification) => {
        let data = payload.nested(7);
        let flags = WireFields::new("DeathWatchNotificationData", &data);
        Ok(SystemMessage::DeathWatchNotification {
          actor: self.actor_refs().decode(&data.nested(1))?,
          existence_confirmed: flags.flag(2, "existenceConfirmed")?,
          address_terminated: flags.flag(3, "addressTerminated")?,
        })
      },
      | None => Err(fields.invalid(&format!("unknown type [{tag}]"))),
    }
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
