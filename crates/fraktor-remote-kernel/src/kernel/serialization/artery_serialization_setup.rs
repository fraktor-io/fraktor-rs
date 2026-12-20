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

//! Registers [`ArteryMessageSerializer`] and its 16 control message bindings in a
//! [`SerializationSetup`].

use alloc::{boxed::Box, vec, vec::Vec};

use fraktor_actor_kernel::kernel::{
  serialization::{
    setup::{SerializationSetup, SerializerDetails, SerializerFactoryContext},
    SerializableType, Serializer,
  },
  sync::Arc,
};

use super::{
  artery::{
    ActorRefCompressionAdvertisement, ActorRefCompressionAdvertisementAck, ActorSystemTerminating,
    ActorSystemTerminatingAck, ArteryHeartbeat, ArteryHeartbeatRsp, ClassManifestCompressionAdvertisement,
    ClassManifestCompressionAdvertisementAck, Flush, FlushAck, Quarantined, SystemMessageDeliveryAck,
    SystemMessageDeliveryEnvelope, SystemMessageDeliveryNack,
  },
  ArteryMessageSerializer, CompressionLimits,
};
use crate::kernel::control::{HandshakeReq, HandshakeRsp};

/// Builds a [`SerializationSetup`] that installs [`ArteryMessageSerializer`] for all Artery
/// control messages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArterySerializationSetup;

impl ArterySerializationSetup {
  /// Returns a [`SerializationSetup`] using default [`CompressionLimits`].
  #[must_use]
  pub fn setup() -> SerializationSetup {
    Self::with_limits(CompressionLimits::default())
  }

  /// Returns a [`SerializationSetup`] with explicit [`CompressionLimits`].
  #[must_use]
  pub fn with_limits(limits: CompressionLimits) -> SerializationSetup {
    SerializationSetup::new(move |cx: &mut SerializerFactoryContext<'_>| {
      let id = cx.identifier_from_config(ArteryMessageSerializer::NAME).unwrap_or(ArteryMessageSerializer::DEFAULT_ID);
      let serializer: Arc<dyn Serializer> =
        Arc::from(
          Box::new(ArteryMessageSerializer::with_config(cx.system().downgrade(), id, limits)) as Box<dyn Serializer>
        );
      let bindings = Self::register_types(cx);
      vec![SerializerDetails::new("pekko-artery", serializer, bindings)]
    })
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
