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

//! How the remote serializers write and read an actor reference.

use alloc::{string::String, vec::Vec};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem},
  serialization::SerializationError,
};

use super::{actor_ref_resolve_caches::ActorRefResolveCaches, wire_fields::WireFields};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Writes a reference as its path with the address of its system, and resolves such a path again
/// (`Serialization.scala:69-91`, `RemoteActorRefProvider.scala:573-615`).
pub(super) struct ActorRefFormat<'a> {
  system: &'a WeakActorSystem,
  default_address: Option<&'a Address>,
  resolve_caches: Option<&'a ActorRefResolveCaches>,
}

impl<'a> ActorRefFormat<'a> {
  pub(super) const fn new(
    system: &'a WeakActorSystem,
    default_address: Option<&'a Address>,
    resolve_caches: Option<&'a ActorRefResolveCaches>,
  ) -> Self {
    Self { system, default_address, resolve_caches }
  }

  /// Returns the path of `reference`, or nothing for `noSender`, Pekko's `null`.
  pub(super) fn serialized_path(&self, reference: &ActorRef) -> String {
    if reference.is_no_sender() {
      return String::new();
    }
    reference.path().with_uid(reference.uid()).to_serialization_format_with_address(&self.address_of(reference))
  }

  /// Returns the reference that `text` names, from the caches of the system if there are any
  /// (`RemoteActorRefProvider.scala:573-582`).
  pub(super) fn resolve(&self, text: String) -> ActorRef {
    match self.resolve_caches {
      | Some(caches) => caches.resolve(text),
      | None => Self::resolve_anew(self.system, &text),
    }
  }

  /// Returns the reference that the provider of the system has for `text`, or dead letters when it is no path
  /// (`RemoteActorRefProvider.scala:588-634`).
  pub(super) fn resolve_anew(system: &WeakActorSystem, text: &str) -> ActorRef {
    let Some(path) = ActorPath::from_string(text) else {
      return system.dead_letters();
    };
    if path == ActorRef::ignore().path() {
      return ActorRef::ignore();
    }
    system.resolve_actor_ref(&path)
  }

  /// Writes `ContainerFormats.ActorRef`.
  pub(super) fn encode(&self, reference: &ActorRef) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    self.write(reference, &mut writer);
    writer.finish()
  }

  /// Appends the fields of `ContainerFormats.ActorRef` to `writer`.
  pub(super) fn write(&self, reference: &ActorRef, writer: &mut ProtoWriter) {
    writer.bytes::<1>(self.serialized_path(reference).as_bytes());
  }

  /// Reads `ContainerFormats.ActorRef`.
  pub(super) fn decode(&self, payload: &ControlPayload<'_>) -> Result<ActorRef, SerializationError> {
    Ok(self.resolve(WireFields::new("ActorRef", payload).text(1, "path")?))
  }

  fn address_of(&self, reference: &ActorRef) -> Address {
    if let Some(origin) = self.system.foreign_cell_origin_address(reference) {
      return origin;
    }
    self.default_address.cloned().unwrap_or_else(|| self.local_root_address())
  }

  fn local_root_address(&self) -> Address {
    self.system.dead_letters().path().root().address().clone()
  }
}
