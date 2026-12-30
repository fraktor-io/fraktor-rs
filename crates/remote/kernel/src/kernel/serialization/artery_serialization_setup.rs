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

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::ActorSelectionMessage,
    deploy::{DefaultResizer, LocalScope},
    error::{ActorInitializationError, ActorKilledError, InvalidActorNameError, InvalidMessageError},
    ActorIdentity, Identify, Kill, PoisonPill, Status,
  },
  dispatch::SystemMessage,
  message::Message,
  pattern::{StatusReply, StatusReplyAck},
  routing::{
    router_config::{FromConfig, RouterConfig},
    TimeoutError,
  },
  serialization::{
    setup::{SerializationSetup, SerializerDetails, SerializerFactoryContext},
    SerializableType, SerializableTypes, Serializer,
  },
  sync::Arc,
  Done,
};
use fraktor_stream_kernel::kernel::traversal::NotUsed;

use super::{
  actor_ref_resolve_caches::ActorRefResolveCachesId,
  artery::{
    ActorRefCompressionAdvertisement, ActorRefCompressionAdvertisementAck, ActorSystemTerminating,
    ActorSystemTerminatingAck, ArteryHeartbeat, ArteryHeartbeatRsp, ClassManifestCompressionAdvertisement,
    ClassManifestCompressionAdvertisementAck, Flush, FlushAck, Quarantined, SystemMessageDeliveryAck,
    SystemMessageDeliveryEnvelope, SystemMessageDeliveryNack,
  },
  protobuf::{ProtobufSerializer, ProtobufTypeRegistry},
  remote_deployment::{
    ActorFactoryRegistry, Config, DaemonMsgCreate, DaemonMsgCreateSerializer, RemoteDeploymentAllowList,
  },
  throwable::ThrowableTypeRegistry,
  ArteryMessageSerializer, CompressionLimits, JavaOptional, MessageContainerSerializer, MiscMessageSerializer,
  SystemMessageSerializer, ThrowableNotSerializableError,
};
use crate::kernel::{
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  remote_deployer::RemoteScope,
  remote_watcher::heartbeat_message::{RemoteWatcherHeartbeat, RemoteWatcherHeartbeatRsp},
};

/// The parent of the control messages (`Control.scala:36`).
const ARTERY_MESSAGE: &str = "org.apache.pekko.remote.artery.ArteryMessage";
/// The parent of every type here whose values the JVM can serialize. The library binds it by default
/// (`actor/src/main/resources/reference.conf:866`).
const SERIALIZABLE: &str = "java.io.Serializable";
/// The alias of the Java serializer in `serializers` (`actor/src/main/resources/reference.conf:848`).
const JAVA: &str = "java";

/// Builds a [`SerializationSetup`] that installs the serializers of remoting: the one of the Artery
/// control messages, and those of system messages, selections, remote deployments, the small messages
/// of the actor module, and Protobuf messages.
///
/// The types of the Protobuf messages come from the [`ProtobufTypeRegistry`] in the setup of the actor
/// system, and those of the failures from its [`ThrowableTypeRegistry`].
///
/// Only [`with_remote_deployment`](Self::with_remote_deployment) lets peers deploy actors. The other
/// setups know no actor factory, so a deployment that arrives is refused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArterySerializationSetup;

impl ArterySerializationSetup {
  /// Returns a [`SerializationSetup`] using default [`CompressionLimits`].
  #[must_use]
  pub fn setup() -> SerializationSetup {
    Self::with_remote_deployment(
      CompressionLimits::default(),
      None,
      ActorFactoryRegistry::new(),
      RemoteDeploymentAllowList::disabled(),
    )
  }

  /// Returns a [`SerializationSetup`] with explicit [`CompressionLimits`].
  #[must_use]
  pub fn with_limits(limits: CompressionLimits) -> SerializationSetup {
    Self::with_remote_deployment(limits, None, ActorFactoryRegistry::new(), RemoteDeploymentAllowList::disabled())
  }

  /// Returns a [`SerializationSetup`] with default [`CompressionLimits`] and an explicit transport
  /// address for hostless local actor refs.
  #[must_use]
  pub fn with_default_address(default_address: Address) -> SerializationSetup {
    Self::with_config(CompressionLimits::default(), default_address)
  }

  /// Returns a [`SerializationSetup`] with explicit [`CompressionLimits`] and transport address.
  #[must_use]
  pub fn with_config(limits: CompressionLimits, default_address: Address) -> SerializationSetup {
    Self::with_remote_deployment(
      limits,
      Some(default_address),
      ActorFactoryRegistry::new(),
      RemoteDeploymentAllowList::disabled(),
    )
  }

  /// Returns a [`SerializationSetup`] that lets peers deploy the classes of `factories`, as far as
  /// `allow_list` does not refuse them.
  ///
  /// # Panics
  ///
  /// This call does not panic. The returned setup panics while it creates the serializers when the
  /// actor system cannot register the extension that holds the caches for resolved actor references.
  #[must_use]
  pub fn with_remote_deployment(
    limits: CompressionLimits,
    default_address: Option<Address>,
    factories: ActorFactoryRegistry,
    allow_list: RemoteDeploymentAllowList,
  ) -> SerializationSetup {
    SerializationSetup::new(move |cx: &mut SerializerFactoryContext<'_>| {
      let id = |cx: &SerializerFactoryContext<'_>, name, default| cx.identifier_from_config(name).unwrap_or(default);
      let artery_id = id(cx, ArteryMessageSerializer::NAME, ArteryMessageSerializer::DEFAULT_ID);
      let container_id = id(cx, MessageContainerSerializer::NAME, MessageContainerSerializer::DEFAULT_ID);
      let deployment_id = id(cx, DaemonMsgCreateSerializer::NAME, DaemonMsgCreateSerializer::DEFAULT_ID);
      let misc_id = id(cx, MiscMessageSerializer::NAME, MiscMessageSerializer::DEFAULT_ID);
      let system_id = id(cx, SystemMessageSerializer::NAME, SystemMessageSerializer::DEFAULT_ID);
      let protobuf_id = id(cx, ProtobufSerializer::NAME, ProtobufSerializer::DEFAULT_ID);
      let registry = cx.system().setup().get::<ProtobufTypeRegistry>().cloned().unwrap_or_default();
      let protobuf_types = registry.register_in(cx.types());
      // `GeneratedMessage` extends `Serializable` (`reference.conf:39-42`).
      let protobuf_types = Self::serializable(cx, protobuf_types);
      let throwables = cx.system().setup().get::<ThrowableTypeRegistry>().cloned().unwrap_or_default();
      throwables.register_in(cx.types());
      cx.types().declare_subclass(ThrowableTypeRegistry::THROWABLE, SERIALIZABLE);
      cx.add_reference_binding(ThrowableTypeRegistry::THROWABLE, JAVA);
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
      let deployments = DaemonMsgCreateSerializer::new(
        system.clone(),
        deployment_id,
        default_address.clone(),
        factories.clone(),
        allow_list.clone(),
      );
      let system_messages = SystemMessageSerializer::new(system, system_id, default_address.clone());
      vec![
        SerializerDetails::new(
          "artery",
          Self::shared(artery.with_resolve_caches(caches.clone())),
          Self::register_types(cx),
        ),
        SerializerDetails::new("pekko-containers", Self::shared(containers), Self::register_container_types(cx)),
        SerializerDetails::new(
          "daemon-create",
          Self::shared(deployments.with_resolve_caches(caches.clone())),
          Self::register_deployment_types(cx),
        ),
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
        SerializerDetails::new("proto", Self::shared(protobuf), Self::without_settings(cx, protobuf_types)),
      ]
    })
  }

  fn shared(serializer: impl Serializer) -> Arc<dyn Serializer> {
    Arc::from(Box::new(serializer) as Box<dyn Serializer>)
  }

  /// Declares the types as subtypes of `java.io.Serializable`, so that one whose row the alias `none`
  /// removes has the serializer of that type (`Serialization.scala:317-324,463-466`).
  fn serializable(cx: &mut SerializerFactoryContext<'_>, types: Vec<SerializableType>) -> Vec<SerializableType> {
    for class in &types {
      cx.types().declare_subclass(class.name(), SERIALIZABLE);
    }
    types
  }

  /// Leaves out the types that have a setting, which replaces the row of `reference.conf:30-113`.
  fn without_settings(cx: &SerializerFactoryContext<'_>, mut types: Vec<SerializableType>) -> Vec<SerializableType> {
    types.retain(|class| cx.binding_from_config(class.name()).is_none());
    types
  }

  fn register_container_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = vec![cx.types().register::<ActorSelectionMessage>("org.apache.pekko.actor.ActorSelectionMessage")];
    let types = Self::serializable(cx, types);
    Self::without_settings(cx, types)
  }

  fn register_deployment_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = vec![cx.types().register::<DaemonMsgCreate>("org.apache.pekko.remote.DaemonMsgCreate")];
    let types = Self::serializable(cx, types);
    Self::without_settings(cx, types)
  }

  fn register_system_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = vec![cx.types().register::<SystemMessage>("org.apache.pekko.dispatch.sysmsg.SystemMessage")];
    let types = Self::serializable(cx, types);
    Self::without_settings(cx, types)
  }

  /// Binds the types of `reference.conf` that the workspace has. One Rust type stands for the
  /// subclasses of `Status`, `Option` and the pools, so it has the name of their common parent.
  fn register_misc_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = cx.types();
    let types = vec![
      types.register::<Identify>("org.apache.pekko.actor.Identify"),
      types.register::<ActorIdentity>("org.apache.pekko.actor.ActorIdentity"),
      types.register::<Option<Message>>("scala.Option"),
      types.register::<Status>("org.apache.pekko.actor.Status$Status"),
      types.register::<ActorRef>("org.apache.pekko.actor.ActorRef"),
      types.register::<PoisonPill>("org.apache.pekko.actor.PoisonPill$"),
      types.register::<Kill>("org.apache.pekko.actor.Kill$"),
      types.register::<RemoteWatcherHeartbeat>("org.apache.pekko.remote.RemoteWatcher$Heartbeat$"),
      types.register::<RemoteWatcherHeartbeatRsp>("org.apache.pekko.remote.RemoteWatcher$HeartbeatRsp"),
      types.register::<Done>("org.apache.pekko.Done"),
      types.register::<NotUsed>("org.apache.pekko.NotUsed"),
      types.register::<Address>("org.apache.pekko.actor.Address"),
      types.register::<UniqueAddress>("org.apache.pekko.remote.UniqueAddress"),
      types.register_scope::<LocalScope>("org.apache.pekko.actor.LocalScope$"),
      types.register_scope::<RemoteScope>("org.apache.pekko.remote.RemoteScope"),
      types.register::<Config>("com.typesafe.config.Config"),
      types.register::<FromConfig>("org.apache.pekko.routing.FromConfig"),
      types.register::<DefaultResizer>("org.apache.pekko.routing.DefaultResizer"),
      types.register::<RouterConfig>("org.apache.pekko.routing.Pool"),
    ];
    let mut types = Self::serializable(cx, types);
    // The JVM cannot serialize these two (`StatusReply.scala:39`).
    types.push(cx.types().register::<JavaOptional>("java.util.Optional"));
    types.push(cx.types().register::<StatusReply>("org.apache.pekko.pattern.StatusReply"));
    Self::register_status_reply_ack(cx.types());
    types.extend(Self::register_failure_types(cx));
    Self::without_settings(cx, types)
  }

  /// Registers the type of `StatusReply::ack` as a subclass of `StatusReply`, whose binding it has then, also when
  /// a setting replaces or removes that one. On the JVM both are the class `StatusReply` (`StatusReply.scala:39,80`),
  /// and the name of the subclass is of this port.
  fn register_status_reply_ack(types: &mut SerializableTypes) {
    let ack = types.register::<StatusReply<StatusReplyAck>>("org.apache.pekko.pattern.StatusReply$Ack");
    types.declare_subclass(ack.name(), "org.apache.pekko.pattern.StatusReply");
  }

  /// Registers the failures of `reference.conf:65-71`, whose parents the [`ThrowableTypeRegistry`] declares.
  fn register_failure_types(cx: &mut SerializerFactoryContext<'_>) -> [SerializableType; 6] {
    let types = cx.types();
    [
      types.register::<ActorInitializationError>("org.apache.pekko.actor.ActorInitializationException"),
      types.register::<ActorKilledError>("org.apache.pekko.actor.ActorKilledException"),
      types.register::<InvalidActorNameError>("org.apache.pekko.actor.InvalidActorNameException"),
      types.register::<InvalidMessageError>("org.apache.pekko.actor.InvalidMessageException"),
      types.register::<TimeoutError>("java.util.concurrent.TimeoutException"),
      types.register::<ThrowableNotSerializableError>(
        "org.apache.pekko.remote.serialization.ThrowableNotSerializableException",
      ),
    ]
  }

  /// Binds the parent of the control messages alone, so that a binding of one of them is more specific.
  fn register_types(cx: &mut SerializerFactoryContext<'_>) -> Vec<SerializableType> {
    let types = cx.types();
    let control_messages = [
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
    ];
    let artery_message = types.register_abstract(ARTERY_MESSAGE);
    for control_message in &control_messages {
      types.declare_subclass(control_message.name(), ARTERY_MESSAGE);
    }
    let types = Self::serializable(cx, vec![artery_message]);
    Self::without_settings(cx, types)
  }
}
