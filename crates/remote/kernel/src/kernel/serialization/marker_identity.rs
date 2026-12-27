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

//! What names a control marker on the wire (`Codecs.scala:750-761,810-821`).

use alloc::{borrow::Cow, format};

use fraktor_actor_kernel::kernel::{
  actor::actor_system::WeakActorSystem,
  message::Message,
  serialization::{SerializationError, SerializationExtension, Serializers},
};
use fraktor_stream_kernel::kernel::error::StreamError;

use crate::kernel::envelope::{EnvelopeHeader, HeaderRef};

/// The identifier and the manifest that the serializer bound to one marker writes.
pub(crate) struct MarkerIdentity {
  serializer: u32,
  manifest: Cow<'static, str>,
}

impl MarkerIdentity {
  /// Asks the serializer that `system` binds to `marker`. Each marker can have its own.
  pub(crate) fn of(system: &WeakActorSystem, marker: &Message) -> Result<Self, StreamError> {
    let serialization = system
      .extension(&SerializationExtension)
      .map_err(|error| StreamError::from_message(format!("codec stages require serialization: {error}")))?;
    let unbound = |error: SerializationError| {
      StreamError::from_message(format!("no serializer names the marker [{}]: {error}", marker.payload_type_name()))
    };
    let serializer = serialization.find_serializer_for(marker).map_err(unbound)?;
    let manifest = Serializers::manifest_for(serializer.as_ref(), marker, serialization.types()).map_err(unbound)?;
    Ok(Self { serializer: serializer.identifier().value() as u32, manifest })
  }

  /// Whether `header` is that of the marker.
  pub(crate) fn matches(&self, header: &EnvelopeHeader) -> bool {
    header.serializer == self.serializer
      && matches!(&header.manifest, HeaderRef::Literal(text) if text.as_ref() == self.manifest)
  }
}
