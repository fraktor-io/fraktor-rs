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

//! `MiscMessageSerializer` (`MiscMessageSerializer.scala:43-673`, `ContainerFormats.proto:42-98`,
//! `WireFormats.proto:154-215`).

use alloc::{
  borrow::Cow,
  format,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::WeakActorSystem,
    deploy::{DefaultResizer, LocalScope},
    error::ActorInitializationError,
    ActorIdentity, Identify, Kill, PoisonPill, Status,
  },
  message::Message,
  pattern::{ErrorMessage, StatusReply, StatusReplyAck},
  routing::router_config::{FromConfig, PoolKind, RouterConfig},
  serialization::{
    DeserializeContext, NullSerializer, SerializableType, SerializationError, SerializationErrorKind, Serializer,
    SerializerId, SerializerWithStringManifest,
  },
  sync::Arc,
  Done,
};
use fraktor_stream_kernel::kernel::traversal::NotUsed;

use super::{
  actor_ref_format::ActorRefFormat, actor_ref_resolve_caches::ActorRefResolveCaches, payload_support::PayloadSupport,
  remote_deployment::Config, router_format::RouterFormat, throwable::ThrowableSupport, wire_fields::WireFields,
  JavaOptional, ThrowableNotSerializableError,
};
use crate::kernel::{
  control::{ControlPayload, ProtoWriter, UniqueAddress},
  remote_deployer::RemoteScope,
  remote_watcher::heartbeat_message::{RemoteWatcherHeartbeat, RemoteWatcherHeartbeatRsp},
  routing::RemoteRouterConfig,
};

/// Wire serializer of the small messages of the actor module (`serializer id = 16`).
///
/// Mirrors `org.apache.pekko.remote.serialization.MiscMessageSerializer` for the types this
/// workspace has. Scala's `Option[Any]` is an `Option<Message>`, and a `java.util.Optional` is a [`JavaOptional`].
#[derive(Clone)]
pub struct MiscMessageSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
  default_address: Option<Address>,
  resolve_caches: Option<Arc<ActorRefResolveCaches>>,
}

impl MiscMessageSerializer {
  const ACTOR_IDENTITY: &'static str = "B";
  const ACTOR_INITIALIZATION_EXCEPTION: &'static str = "AIEX";
  const ACTOR_REF: &'static str = "G";
  const ADDRESS: &'static str = "AD";
  const BALANCING_POOL: &'static str = "ROBAP";
  const BROADCAST_POOL: &'static str = "ROBP";
  const CONFIG: &'static str = "CF";
  const DEFAULT_RESIZER: &'static str = "DR";
  /// Default Pekko wire identifier (`16`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(16);
  const DONE: &'static str = "DONE";
  const FROM_CONFIG: &'static str = "FC";
  const IDENTIFY: &'static str = "A";
  const KILL: &'static str = "K";
  const LOCAL_SCOPE: &'static str = "LS";
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.MiscMessageSerializer";
  const NOT_USED: &'static str = "NU";
  const OPTION: &'static str = "C";
  const OPTIONAL: &'static str = "H";
  const POISON_PILL: &'static str = "P";
  const RANDOM_POOL: &'static str = "RORP";
  const REMOTE_ROUTER_CONFIG: &'static str = "RORRC";
  const REMOTE_SCOPE: &'static str = "RS";
  const REMOTE_WATCHER_HEARTBEAT: &'static str = "RWHB";
  const REMOTE_WATCHER_HEARTBEAT_RSP: &'static str = "RWHR";
  const ROUND_ROBIN_POOL: &'static str = "RORRP";
  const SCATTER_GATHER_POOL: &'static str = "ROSGP";
  const STATUS_FAILURE: &'static str = "E";
  const STATUS_REPLY_ACK: &'static str = "SA";
  const STATUS_REPLY_ERROR_EXCEPTION: &'static str = "SE";
  const STATUS_REPLY_ERROR_MESSAGE: &'static str = "SM";
  const STATUS_REPLY_SUCCESS: &'static str = "S";
  const STATUS_SUCCESS: &'static str = "D";
  const TAIL_CHOPPING_POOL: &'static str = "ROTCP";
  const THROWABLE: &'static str = "F";
  const THROWABLE_NOT_SERIALIZABLE_EXCEPTION: &'static str = "TNSEX";
  const UNIQUE_ADDRESS: &'static str = "UD";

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

  const fn payloads(&self) -> PayloadSupport<'_> {
    PayloadSupport::new(&self.system)
  }

  fn throwables(&self) -> ThrowableSupport<'_> {
    ThrowableSupport::new(&self.system)
  }

  const fn routers(&self) -> RouterFormat<'_> {
    RouterFormat::new(&self.system)
  }

  fn manifest_of(&self, message: &Message) -> Option<&'static str> {
    if message.is::<Identify>() {
      return Some(Self::IDENTIFY);
    }
    if message.is::<ActorIdentity>() {
      return Some(Self::ACTOR_IDENTITY);
    }
    if message.is::<Option<Message>>() {
      return Some(Self::OPTION);
    }
    if message.is::<JavaOptional>() {
      return Some(Self::OPTIONAL);
    }
    if message.is::<ActorRef>() {
      return Some(Self::ACTOR_REF);
    }
    if let Some(status) = message.downcast_ref::<Status>() {
      return Some(if status.is_success() { Self::STATUS_SUCCESS } else { Self::STATUS_FAILURE });
    }
    if let Some(reply) = message.downcast_ref::<StatusReply>() {
      return Some(Self::status_reply_manifest(reply));
    }
    if message.is::<ActorInitializationError>() {
      return Some(Self::ACTOR_INITIALIZATION_EXCEPTION);
    }
    if message.is::<ThrowableNotSerializableError>() {
      return Some(Self::THROWABLE_NOT_SERIALIZABLE_EXCEPTION);
    }
    // Pekko asks for a `Throwable` before it asks for the values. No value is one, and the failures are
    // the only types that have to be looked up.
    Self::value_manifest(message).or_else(|| self.throwables().is_throwable(message).then_some(Self::THROWABLE))
  }

  fn value_manifest(message: &Message) -> Option<&'static str> {
    if message.is::<PoisonPill>() {
      return Some(Self::POISON_PILL);
    }
    if message.is::<Kill>() {
      return Some(Self::KILL);
    }
    if message.is::<RemoteWatcherHeartbeat>() {
      return Some(Self::REMOTE_WATCHER_HEARTBEAT);
    }
    if message.is::<Done>() {
      return Some(Self::DONE);
    }
    if message.is::<NotUsed>() {
      return Some(Self::NOT_USED);
    }
    if message.is::<Address>() {
      return Some(Self::ADDRESS);
    }
    if message.is::<UniqueAddress>() {
      return Some(Self::UNIQUE_ADDRESS);
    }
    if message.is::<RemoteWatcherHeartbeatRsp>() {
      return Some(Self::REMOTE_WATCHER_HEARTBEAT_RSP);
    }
    if message.is::<LocalScope>() {
      return Some(Self::LOCAL_SCOPE);
    }
    if message.is::<RemoteScope>() {
      return Some(Self::REMOTE_SCOPE);
    }
    if message.is::<Config>() {
      return Some(Self::CONFIG);
    }
    if message.is::<FromConfig>() {
      return Some(Self::FROM_CONFIG);
    }
    if message.is::<DefaultResizer>() {
      return Some(Self::DEFAULT_RESIZER);
    }
    message.downcast_ref::<RouterConfig>().and_then(Self::router_manifest)
  }

  fn status_reply_manifest(reply: &StatusReply) -> &'static str {
    match reply.get_value() {
      | Ok(value) if value.is::<StatusReplyAck>() => Self::STATUS_REPLY_ACK,
      | Ok(_) => Self::STATUS_REPLY_SUCCESS,
      | Err(error) if error.is::<ErrorMessage>() => Self::STATUS_REPLY_ERROR_MESSAGE,
      | Err(_) => Self::STATUS_REPLY_ERROR_EXCEPTION,
    }
  }

  /// Returns the manifest of a pool. Pekko asks for each class. A remote pool is a class of its own there, and here
  /// a pool that knows its nodes, so it is asked for first (`MiscMessageSerializer.scala:390`).
  fn router_manifest(router: &RouterConfig) -> Option<&'static str> {
    if RemoteRouterConfig::from_pool(router).is_some() {
      Some(Self::REMOTE_ROUTER_CONFIG)
    } else {
      Self::pool_manifest(router)
    }
  }

  /// Returns the manifest of the local pools the wire knows. A smallest mailbox pool is bound to this
  /// serializer, which then refuses it (`reference.conf`, `MiscMessageSerializer.scala:429-430`).
  const fn pool_manifest(router: &RouterConfig) -> Option<&'static str> {
    match &router.pool {
      | PoolKind::Balancing => Some(Self::BALANCING_POOL),
      | PoolKind::Broadcast => Some(Self::BROADCAST_POOL),
      | PoolKind::Random => Some(Self::RANDOM_POOL),
      | PoolKind::RoundRobin => Some(Self::ROUND_ROBIN_POOL),
      | PoolKind::ScatterGatherFirstCompleted { .. } => Some(Self::SCATTER_GATHER_POOL),
      | PoolKind::TailChopping { .. } => Some(Self::TAIL_CHOPPING_POOL),
      | PoolKind::SmallestMailbox | PoolKind::ConsistentHashing { .. } => None,
    }
  }

  fn encode(&self, message: &Message) -> Option<Result<Vec<u8>, SerializationError>> {
    if let Some(identify) = message.downcast_ref::<Identify>() {
      return Some(self.payloads().encode(identify.message_id()).map(|id| Self::enclose(&id)));
    }
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      return Some(self.encode_identity(identity));
    }
    if let Some(option) = message.downcast_ref::<Option<Message>>() {
      return Some(self.encode_option(option.as_ref()));
    }
    if let Some(optional) = message.downcast_ref::<JavaOptional>() {
      return Some(self.encode_option(optional.get()));
    }
    if let Some(reference) = message.downcast_ref::<ActorRef>() {
      return Some(Ok(self.actor_refs().encode(reference)));
    }
    if let Some(status) = message.downcast_ref::<Status>() {
      return Some(self.encode_status(status));
    }
    if let Some(reply) = message.downcast_ref::<StatusReply>() {
      return Some(self.encode_status_reply(reply));
    }
    if let Some(exception) = message.downcast_ref::<ActorInitializationError>() {
      return Some(self.encode_initialization_exception(exception));
    }
    if let Some(exception) = message.downcast_ref::<ThrowableNotSerializableError>() {
      return Some(Ok(Self::encode_not_serializable(exception)));
    }
    self.encode_value(message).or_else(|| self.throwables().encode(message))
  }

  fn encode_value(&self, message: &Message) -> Option<Result<Vec<u8>, SerializationError>> {
    if message.is::<PoisonPill>()
      || message.is::<Kill>()
      || message.is::<RemoteWatcherHeartbeat>()
      || message.is::<LocalScope>()
      || message.is::<NotUsed>()
      || message.is::<Done>()
    {
      return Some(Ok(Vec::new()));
    }
    if let Some(response) = message.downcast_ref::<RemoteWatcherHeartbeatRsp>() {
      return Some(Ok(Self::encode_heartbeat_rsp(*response)));
    }
    if let Some(address) = message.downcast_ref::<Address>() {
      return Some(Self::encode_address(address));
    }
    if let Some(scope) = message.downcast_ref::<RemoteScope>() {
      return Some(Self::encode_address(&scope.node).map(|node| Self::enclose(&node)));
    }
    if let Some(address) = message.downcast_ref::<UniqueAddress>() {
      return Some(address.encode().map_err(|_| Self::incomplete_address(address.address())));
    }
    if let Some(config) = message.downcast_ref::<Config>() {
      return Some(config.encode());
    }
    if let Some(config) = message.downcast_ref::<FromConfig>() {
      return Some(self.routers().encode_from_config(config));
    }
    if let Some(resizer) = message.downcast_ref::<DefaultResizer>() {
      return Some(Ok(RouterFormat::encode_default_resizer(resizer)));
    }
    let router = message.downcast_ref::<RouterConfig>()?;
    if let Some(remote) = RemoteRouterConfig::from_pool(router) {
      return Some(self.routers().encode_remote_router(&remote, Self::encode_address));
    }
    Self::pool_manifest(router).map(|_| self.routers().encode_pool(router))
  }

  /// Writes a message whose only field, number 1, is an embedded message.
  fn enclose(embedded: &[u8]) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(embedded);
    writer.finish()
  }

  fn encode_option(&self, value: Option<&Message>) -> Result<Vec<u8>, SerializationError> {
    value.map_or_else(|| Ok(Vec::new()), |value| self.payloads().encode(value).map(|value| Self::enclose(&value)))
  }

  fn encode_identity(&self, identity: &ActorIdentity) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.payloads().encode(identity.correlation_id())?);
    if let Some(reference) = identity.actor_ref() {
      writer.bytes::<2>(&self.actor_refs().encode(reference));
    }
    Ok(writer.finish())
  }

  fn encode_status(&self, status: &Status) -> Result<Vec<u8>, SerializationError> {
    match (status.value(), status.cause()) {
      | (Some(value), _) => self.payloads().encode(value),
      | (None, Some(cause)) => self.throwables().enclose(cause, status.cause_type()),
      | (None, None) => self.payloads().encode(&NullSerializer::null_message()),
    }
  }

  fn encode_status_reply(&self, reply: &StatusReply) -> Result<Vec<u8>, SerializationError> {
    match reply.get_value() {
      | Ok(value) if value.is::<StatusReplyAck>() => Ok(Vec::new()),
      | Ok(value) => self.payloads().encode(value),
      | Err(error) => match error.downcast_ref::<ErrorMessage>() {
        | Some(text) => Ok(Self::enclose(text.message().as_bytes())),
        | None => self.throwables().enclose(error, reply.error_type()),
      },
    }
  }

  /// Writes the text with the path of the actor in front of it, as `getMessage` returns it
  /// (`MiscMessageSerializer.scala:159-164`).
  fn encode_initialization_exception(
    &self,
    exception: &ActorInitializationError,
  ) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    if let Some(actor) = exception.actor() {
      writer.bytes::<1>(&self.actor_refs().encode(actor));
    }
    writer.bytes::<2>(exception.to_string().as_bytes());
    let cause = match exception.cause() {
      | Some(cause) => self.throwables().enclose_actor_error(cause),
      | None => self.throwables().enclose_restart(None),
    };
    writer.bytes::<3>(&cause?);
    Ok(writer.finish())
  }

  fn encode_not_serializable(exception: &ThrowableNotSerializableError) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(exception.to_string().as_bytes());
    writer.bytes::<2>(exception.original_message().as_bytes());
    writer.bytes::<3>(exception.original_class_name().as_bytes());
    writer.finish()
  }

  /// Writes the `Int` as a `uint64`, widened with its sign (`MiscMessageSerializer.scala:124-126`).
  fn encode_heartbeat_rsp(response: RemoteWatcherHeartbeatRsp) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(i64::from(response.address_uid()).cast_unsigned());
    writer.finish()
  }

  fn encode_address(address: &Address) -> Result<Vec<u8>, SerializationError> {
    let (host, port) = address.host().zip(address.port()).ok_or_else(|| Self::incomplete_address(address))?;
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(address.system().as_bytes());
    writer.bytes::<2>(host.as_bytes());
    writer.varint::<3>(u64::from(port));
    writer.bytes::<4>(address.protocol().as_bytes());
    Ok(writer.finish())
  }

  fn incomplete_address(address: &Address) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::IllegalArgument,
      format!("Address [{}://{}] could not be serialized: host or port missing.", address.protocol(), address.system()),
    )
  }

  fn decode(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    match manifest {
      | Self::IDENTIFY => Ok(Message::new(Identify::from_message(PayloadSupport::decode(&payload.nested(1), cx)?))),
      | Self::ACTOR_IDENTITY => self.decode_identity(&payload, cx),
      | Self::OPTION => Self::decode_option(bytes, cx).map(Message::new),
      | Self::OPTIONAL => Self::decode_optional(bytes, cx).map(Message::new),
      | Self::ACTOR_REF => self.actor_refs().decode(&payload).map(Message::new),
      | Self::STATUS_SUCCESS => {
        PayloadSupport::decode(&payload, cx).map(|value| Message::new(Status::success_message(value)))
      },
      | Self::STATUS_FAILURE => self.throwables().decode_status(&payload, cx).map(Message::new),
      | Self::STATUS_REPLY_ACK => Ok(Message::new(StatusReply::success(Message::new(StatusReplyAck)))),
      | Self::STATUS_REPLY_SUCCESS => {
        PayloadSupport::decode(&payload, cx).map(|value| Message::new(StatusReply::success(value)))
      },
      | Self::STATUS_REPLY_ERROR_MESSAGE => {
        let text = WireFields::new("StatusReplyErrorMessage", &payload).text(1, "errorMessage")?;
        Ok(Message::new(StatusReply::<Message>::error_message(text)))
      },
      | Self::STATUS_REPLY_ERROR_EXCEPTION => self.throwables().decode_status_reply(&payload, cx).map(Message::new),
      | Self::THROWABLE => self.throwables().decode(bytes, cx),
      | Self::ACTOR_INITIALIZATION_EXCEPTION => self.decode_initialization_exception(&payload, cx),
      | Self::THROWABLE_NOT_SERIALIZABLE_EXCEPTION => {
        let fields = WireFields::new("ThrowableNotSerializable", &payload);
        let (text, class_name) = (fields.text(2, "originalMessage")?, fields.text(3, "originalClassName")?);
        Ok(Message::new(ThrowableNotSerializableError::new(text, class_name)))
      },
      | _ => Self::decode_value(bytes, manifest, cx),
    }
  }

  fn decode_value(
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    match manifest {
      | Self::POISON_PILL => Ok(Message::new(PoisonPill)),
      | Self::KILL => Ok(Message::new(Kill)),
      | Self::REMOTE_WATCHER_HEARTBEAT => Ok(Message::new(RemoteWatcherHeartbeat)),
      | Self::REMOTE_WATCHER_HEARTBEAT_RSP => Self::decode_heartbeat_rsp(bytes).map(Message::new),
      | Self::DONE => Ok(Message::new(Done)),
      | Self::NOT_USED => Ok(Message::new(NotUsed)),
      | Self::LOCAL_SCOPE => Ok(Message::new(LocalScope)),
      | Self::REMOTE_SCOPE => Self::decode_remote_scope(bytes).map(Message::new),
      | Self::ADDRESS => Self::decode_address(bytes).map(Message::new),
      | Self::UNIQUE_ADDRESS => UniqueAddress::decode(bytes).map(Message::new).map_err(|error| {
        SerializationError::new(SerializationErrorKind::NotSerializable, format!("Invalid UniqueAddress: {error:?}"))
      }),
      | Self::CONFIG => Config::decode(bytes).map(Message::new),
      | Self::FROM_CONFIG => RouterFormat::decode_from_config(bytes, cx).map(Message::new),
      | Self::DEFAULT_RESIZER => RouterFormat::decode_default_resizer(bytes).map(Message::new),
      | Self::BALANCING_POOL => RouterFormat::decode_generic_pool(PoolKind::Balancing, bytes, cx).map(Message::new),
      | Self::BROADCAST_POOL => RouterFormat::decode_generic_pool(PoolKind::Broadcast, bytes, cx).map(Message::new),
      | Self::RANDOM_POOL => RouterFormat::decode_generic_pool(PoolKind::Random, bytes, cx).map(Message::new),
      | Self::ROUND_ROBIN_POOL => RouterFormat::decode_generic_pool(PoolKind::RoundRobin, bytes, cx).map(Message::new),
      | Self::REMOTE_ROUTER_CONFIG => {
        RouterFormat::decode_remote_router(bytes, cx, Self::decode_address).map(Message::new)
      },
      | Self::SCATTER_GATHER_POOL => RouterFormat::decode_scatter_gather_pool(bytes, cx).map(Message::new),
      | Self::TAIL_CHOPPING_POOL => RouterFormat::decode_tail_chopping_pool(bytes, cx).map(Message::new),
      | _ => Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("Unimplemented deserialization of message with manifest [{manifest}] in [{}]", Self::NAME),
      )),
    }
  }

  fn decode_identity(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let correlation_id = PayloadSupport::decode(&payload.nested(1), cx)?;
    let reference = match WireFields::new("ActorIdentity", payload).optional_bytes(2)? {
      | Some(_) => Some(self.actor_refs().decode(&payload.nested(2))?),
      | None => None,
    };
    Ok(Message::new(ActorIdentity::from_message(correlation_id, reference)))
  }

  fn decode_option(bytes: &[u8], cx: &mut DeserializeContext<'_>) -> Result<Option<Message>, SerializationError> {
    if bytes.is_empty() {
      return Ok(None);
    }
    let payload = ControlPayload::Message(bytes);
    match WireFields::new("Option", &payload).optional_bytes(1)? {
      | Some(_) => PayloadSupport::decode(&payload.nested(1), cx).map(Some),
      | None => Ok(Some(NullSerializer::null_message())),
    }
  }

  /// Refuses a null value, as `Optional.of` does (`MiscMessageSerializer.scala:473-480`).
  fn decode_optional(bytes: &[u8], cx: &mut DeserializeContext<'_>) -> Result<JavaOptional, SerializationError> {
    Self::decode_option(bytes, cx)?.map_or_else(|| Ok(JavaOptional::empty()), JavaOptional::of)
  }

  /// Reads the text without the path of the actor, which the exception puts in front of it again. A
  /// missing actor is resolved from an empty path (`MiscMessageSerializer.scala:527-541`).
  fn decode_initialization_exception(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let fields = WireFields::new("ActorInitializationException", payload);
    let text = fields.text(2, "message")?;
    fields.bytes(3, "cause")?;
    let actor = match fields.optional_bytes(1)? {
      | Some(_) => Some(self.actor_refs().decode(&payload.nested(1))?),
      | None => None,
    };
    let path = actor.as_ref().map_or_else(|| self.actor_refs().resolve(String::new()).path(), ActorRef::path);
    let own = text.strip_prefix(&path.to_string()).map(|rest| rest.chars().skip(2).collect());
    let cause = self.throwables().decode_optional_error(&payload.nested(3), cx)?;
    Ok(Message::new(ActorInitializationError::from_parts(actor, own.unwrap_or(text), cause)))
  }

  /// Keeps the low 32 bits of the UID, as `getUid.toInt` does (`MiscMessageSerializer.scala:523-525`).
  fn decode_heartbeat_rsp(bytes: &[u8]) -> Result<RemoteWatcherHeartbeatRsp, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    WireFields::new("WatcherHeartbeatResponse", &payload).int(1, "uid").map(RemoteWatcherHeartbeatRsp::new)
  }

  fn decode_remote_scope(bytes: &[u8]) -> Result<RemoteScope, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let node = WireFields::new("RemoteScope", &payload).bytes(1, "node")?;
    Ok(RemoteScope { node: Self::decode_address(node)? })
  }

  fn decode_address(bytes: &[u8]) -> Result<Address, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("AddressData", &payload);
    let (system, host) = (fields.text(1, "system")?, fields.text(2, "hostname")?);
    let port = fields.varint(3, "port")?;
    let port = u16::try_from(port).map_err(|_| fields.invalid(&format!("the port [{port}] is out of range")))?;
    let protocol = fields.optional_text(4)?.unwrap_or_default();
    Ok(Address::with_host_port(&protocol, &system, &host, port))
  }

  fn unsupported(message: &Message) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::IllegalArgument,
      format!("Can't serialize object of type {} in [{}]", message.payload_type_name(), Self::NAME),
    )
  }
}

impl Serializer for MiscMessageSerializer {
  fn identifier(&self) -> SerializerId {
    self.identifier
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    self.encode(message).unwrap_or_else(|| Err(Self::unsupported(message)))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.decode(bytes, manifest.map_or("", SerializableType::name), cx)
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
}

impl SerializerWithStringManifest for MiscMessageSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    self.try_manifest(message).unwrap_or_else(|error| panic!("{error}"))
  }

  fn try_manifest(&self, message: &Message) -> Result<Cow<'static, str>, SerializationError> {
    self.manifest_of(message).map(Cow::Borrowed).ok_or_else(|| Self::unsupported(message))
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.decode(bytes, manifest, cx)
  }
}
