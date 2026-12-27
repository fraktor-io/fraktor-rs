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

use alloc::{format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem, address::AddressDisplay},
  serialization::SerializationError,
};
use fraktor_actor_kernel_domain::actor::Address;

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
    let address = self.address_of(reference);
    let base = reference.path().to_string_with_address(&address);
    match reference.uid() {
      | 0 => base,
      | uid => format!("{base}#{uid}"),
    }
  }

  /// Returns the reference that `text` names, from the caches of the system if there are any
  /// (`RemoteActorRefProvider.scala:573-582`).
  pub(super) fn resolve(&self, text: String) -> ActorRef {
    match self.resolve_caches {
      | Some(caches) => caches.resolve(text),
      | None => self.resolve_anew(&text),
    }
  }

  /// Returns the reference that `text` names, or dead letters when it names none
  /// (`RemoteActorRefProvider.scala:588-615`).
  pub(super) fn resolve_anew(&self, text: &str) -> ActorRef {
    let Some(path) = ActorPath::from_string(text) else {
      return self.system.dead_letters();
    };
    let local_root_address = self.local_root_address();
    let path_address = path.root().address();
    if *path_address == local_root_address {
      return self.system.resolve_actor_ref(&path);
    }
    if self.default_address == Some(path_address) {
      return match Self::with_local_root(&path, &local_root_address) {
        | Some(local_path) => self.system.resolve_actor_ref(&local_path),
        | None => self.system.dead_letters(),
      };
    }
    if path_address.host().is_some() {
      return ActorRef::for_remote_path(path);
    }
    self.system.dead_letters()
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

  fn with_local_root(path: &ActorPath, local_root_address: &Address) -> Option<ActorPath> {
    let mut rebuilt = format!("{}{}", AddressDisplay::new(local_root_address), path.to_string_without_address());
    if let Some((_, fragment)) = path.to_serialization_format().rsplit_once('#') {
      rebuilt.push('#');
      rebuilt.push_str(fragment);
    }
    ActorPath::from_string(&rebuilt)
  }
}
