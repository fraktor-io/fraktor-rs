// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Registers the serializers of remoting and their bindings in a [`SerializationSetup`]
//! (`reference.conf:21-122`).

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::ActorSelectionMessage,
    deploy::{DefaultResizer, Scope},
    error::ActorInitializationException,
    ActorIdentity, Identify, Kill, PoisonPill, Status,
  },
  dispatch::SystemMessage,
  message::Message,
  pattern::StatusReply,
  routing::router_config::{FromConfig, RouterConfig},
  serialization::{
    setup::{SerializationSetup, SerializerDetails, SerializerFactoryContext},
    SerializableType, Serializer,
  },
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;

use super::{
  actor_ref_resolve_caches::ActorRefResolveCachesId,
  artery::{
    ActorRefCompressionAdvertisement, ActorRefCompressionAdvertisementAck, ActorSystemTerminating,
    ActorSystemTerminatingAck, ArteryHeartbeat, ArteryHeartbeatRsp, ClassManifestCompressionAdvertisement,
    ClassManifestCompressionAdvertisementAck, Flush, FlushAck, Quarantined, SystemMessageDeliveryAck,
    SystemMessageDeliveryEnvelope, SystemMessageDeliveryNack,
  },
  protobuf::{ProtobufSerializer, ProtobufTypeRegistry},
  ArteryMessageSerializer, CompressionLimits, MessageContainerSerializer, MiscMessageSerializer,
  SystemMessageSerializer, ThrowableNotSerializableException,
};
use crate::kernel::control::{HandshakeReq, HandshakeRsp, UniqueAddress};

/// Builds a [`SerializationSetup`] that installs the serializers of remoting: the one of the Artery
/// control messages, and those of system messages, selections, the small messages of the actor
/// module, and Protobuf messages.
///
/// The types of the Protobuf messages come from the [`ProtobufTypeRegistry`] in the setup of the actor
/// system.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArterySerializationSetup;

impl ArterySerializationSetup {
  /// Returns a [`SerializationSetup`] using default [`CompressionLimits`].
  #[must_use]
  pub fn setup() -> SerializationSetup {
    Self::build_setup(CompressionLimits::default(), None)
  }

  /// Returns a [`SerializationSetup`] with explicit [`CompressionLimits`].
  #[must_use]
  pub fn with_limits(limits: CompressionLimits) -> SerializationSetup {
    Self::build_setup(limits, None)
  }

  /// Returns a [`SerializationSetup`] with default [`CompressionLimits`] and an explicit transport
  /// address for hostless local actor refs.
  #[must_use]
  pub fn with_default_address(default_address: Address) -> SerializationSetup {
    Self::build_setup(CompressionLimits::default(), Some(default_address))
  }

  /// Returns a [`SerializationSetup`] with explicit [`CompressionLimits`] and transport address.
  #[must_use]
  pub fn with_config(limits: CompressionLimits, default_address: Address) -> SerializationSetup {
    Self::build_setup(limits, Some(default_address))
  }

  fn build_setup(limits: CompressionLimits, default_address: Option<Address>) -> SerializationSetup {
    SerializationSetup::new(move |cx: &mut SerializerFactoryContext<'_>| {
      let id = |cx: &SerializerFactoryContext<'_>, name, default| cx.identifier_from_config(name).unwrap_or(default);
      let artery_id = id(cx, ArteryMessageSerializer::NAME, ArteryMessageSerializer::DEFAULT_ID);
      let container_id = id(cx, MessageContainerSerializer::NAME, MessageContainerSerializer::DEFAULT_ID);
      let misc_id = id(cx, MiscMessageSerializer::NAME, MiscMessageSerializer::DEFAULT_ID);
      let system_id = id(cx, SystemMessageSerializer::NAME, SystemMessageSerializer::DEFAULT_ID);
      let protobuf_id = id(cx, ProtobufSerializer::NAME, ProtobufSerializer::DEFAULT_ID);
      let registry = cx.system().setup().get::<ProtobufTypeRegistry>().cloned().unwrap_or_default();
      let mut protobuf_types = registry.register_in(cx.types());
      // A setting for the same class replaces the binding of `reference.conf:37-46`.
      protobuf_types.retain(|class| cx.binding_from_config(class.name()).is_none());
      let caches = cx
        .system()
        .register_extension(&ActorRefResolveCachesId::new(default_address.clone()))
        .expect("nothing in the creation of the caches can fail or ask for them again");
      let system = cx.system().downgrade();
      let mut artery = ArteryMessageSerializer::with_config(system.clone(), artery_id, limits);
      if let Some(address) = default_address.clone() {
        artery = artery.with_default_address(address);
      }
      let containers = MessageContainerSerializer::new(system.clone(), container_id);
      let misc = MiscMessageSerializer::new(system.clone(), misc_id, default_address.clone());
      let protobuf = ProtobufSerializer::new(system.clone(), protobuf_id, registry);
      let system_messages = SystemMessageSerializer::new(system, system_id, default_address.clone());
      vec![
        SerializerDetails::new(
          "artery",
          Self::shared(artery.with_resolve_caches(caches.clone())),
          Self::register_types(cx),
        ),
        SerializerDetails::new("pekko-containers", Self::shared(containers), Self::register_container_types(cx)),
        SerializerDetails::new(
          "pekko-misc",
          Self::shared(misc.with_resolve_caches(caches.clone())),
          Self::register_misc_types(cx),
        ),
        SerializerDetails::new(
          "pekko-system-msg",
          Self::shared(system_messages.with_resolve_caches(caches)),
          Self::register_system_types(cx),
        ),
        SerializerDetails::new("proto", Self::shared(protobuf), protobuf_types),
      ]
    })
  }

  fn shared(serializer: impl Serializer) -> Arc<dyn Serializer> {
    Arc::from(Box::new(serializer) as Box<dyn Serializer>)
  }

  fn register_container_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    vec![cx.types().register::<ActorSelectionMessage>("org.apache.pekko.actor.ActorSelectionMessage")]
  }

  fn register_system_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    vec![cx.types().register::<SystemMessage>("org.apache.pekko.dispatch.sysmsg.SystemMessage")]
  }

  /// Binds the types of `reference.conf` that the workspace has. One Rust type stands for the
  /// subclasses of `Status`, `Option` and the pools, so it has the name of their common parent.
  fn register_misc_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = cx.types();
    vec![
      types.register::<Identify>("org.apache.pekko.actor.Identify"),
      types.register::<ActorIdentity>("org.apache.pekko.actor.ActorIdentity"),
      types.register::<Option<Message>>("scala.Option"),
      types.register::<Status>("org.apache.pekko.actor.Status$Status"),
      types.register::<ActorRef>("org.apache.pekko.actor.ActorRef"),
      types.register::<PoisonPill>("org.apache.pekko.actor.PoisonPill$"),
      types.register::<Kill>("org.apache.pekko.actor.Kill$"),
      types.register::<Address>("org.apache.pekko.actor.Address"),
      types.register::<UniqueAddress>("org.apache.pekko.remote.UniqueAddress"),
      types.register::<ActorInitializationException>("org.apache.pekko.actor.ActorInitializationException"),
      types.register::<ThrowableNotSerializableException>(
        "org.apache.pekko.remote.serialization.ThrowableNotSerializableException",
      ),
      types.register::<Scope>("org.apache.pekko.actor.LocalScope$"),
      types.register::<FromConfig>("org.apache.pekko.routing.FromConfig"),
      types.register::<DefaultResizer>("org.apache.pekko.routing.DefaultResizer"),
      types.register::<RouterConfig>("org.apache.pekko.routing.Pool"),
      types.register::<StatusReply>("org.apache.pekko.pattern.StatusReply"),
    ]
  }

  fn register_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = cx.types();
    vec![
      types.register::<Quarantined>("org.apache.pekko.remote.artery.Quarantined"),
      types.register::<ActorSystemTerminating>("org.apache.pekko.remote.artery.ActorSystemTerminating"),
      types.register::<ActorSystemTerminatingAck>("org.apache.pekko.remote.artery.ActorSystemTerminatingAck"),
      types.register::<Flush>("org.apache.pekko.remote.artery.Flush$"),
      types.register::<FlushAck>("org.apache.pekko.remote.artery.FlushAck"),
      types.register::<HandshakeReq>("org.apache.pekko.remote.artery.OutboundHandshake$HandshakeReq"),
      types.register::<HandshakeRsp>("org.apache.pekko.remote.artery.OutboundHandshake$HandshakeRsp"),
      types.register::<ActorRefCompressionAdvertisement>(
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ActorRefCompressionAdvertisement",
      ),
      types.register::<ActorRefCompressionAdvertisementAck>(
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ActorRefCompressionAdvertisementAck",
      ),
      types.register::<ClassManifestCompressionAdvertisement>(
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ClassManifestCompressionAdvertisement",
      ),
      types.register::<ClassManifestCompressionAdvertisementAck>(
        "org.apache.pekko.remote.artery.compress.CompressionProtocol$ClassManifestCompressionAdvertisementAck",
      ),
      types.register::<SystemMessageDeliveryEnvelope>(
        "org.apache.pekko.remote.artery.SystemMessageDelivery$SystemMessageEnvelope",
      ),
      types.register::<SystemMessageDeliveryAck>("org.apache.pekko.remote.artery.SystemMessageDelivery$Ack"),
      types.register::<SystemMessageDeliveryNack>("org.apache.pekko.remote.artery.SystemMessageDelivery$Nack"),
      types.register::<ArteryHeartbeat>("org.apache.pekko.remote.RemoteWatcher$ArteryHeartbeat$"),
      types.register::<ArteryHeartbeatRsp>("org.apache.pekko.remote.RemoteWatcher$ArteryHeartbeatRsp"),
    ]
  }
}
