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

//! The configured identifiers that the codec stages compare (`Codecs.scala:750-761,810-821`,
//! `ArteryTransport.scala:346-347,484-497`).

use alloc::format;
use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::{
  actor::{actor_selection::ActorSelectionMessage, actor_system::WeakActorSystem},
  serialization::{Serialization, SerializationExtension},
};
use fraktor_stream_kernel::kernel::error::StreamError;

use crate::kernel::control::HandshakeReq;

/// Identifiers of the serializers that one actor system binds to the messages of remoting.
#[derive(Clone, Copy)]
pub(crate) struct SerializerIdentities {
  artery: u32,
  selection: u32,
}

impl SerializerIdentities {
  /// Reads the bindings of `system`.
  pub(crate) fn of(system: &WeakActorSystem) -> Result<Self, StreamError> {
    let serialization = system
      .extension(&SerializationExtension)
      .map_err(|error| StreamError::from_message(format!("codec stages require serialization: {error}")))?;
    Ok(Self {
      artery: Self::identifier::<HandshakeReq>(&serialization)?,
      selection: Self::identifier::<ActorSelectionMessage>(&serialization)?,
    })
  }

  /// The identifier on frames that hold a control message.
  pub(crate) const fn artery(self) -> u32 {
    self.artery
  }

  /// The identifier on frames that hold an actor selection.
  pub(crate) const fn selection(self) -> u32 {
    self.selection
  }

  fn identifier<T: Any>(serialization: &Serialization) -> Result<u32, StreamError> {
    let serializer = serialization
      .types()
      .by_type_id(TypeId::of::<T>())
      .and_then(|class| serialization.serializer_for(class).ok())
      .ok_or_else(|| StreamError::from_message("no serializer is bound to the messages of remoting"))?;
    Ok(serializer.identifier().value() as u32)
  }
}
