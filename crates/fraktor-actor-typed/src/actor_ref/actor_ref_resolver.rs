// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Serialization and deserialization of typed [`ActorRef`] handles.

use alloc::{format, string::String, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef, actor_system::WeakActorSystem,
    address::AddressDisplay, extension::Extension, logging::Debug, ClassicActorSystemProvider,
  },
  event::EventStream,
};
use fraktor_actor_kernel_domain::actor::{ActorPathUid, Address};

use crate::{
  actor_ref::{actor_ref_resolver_id::ActorRefResolverId, ActorRef},
  internal::adapter::ClassicRef,
};

const DESER_LOGGER: &str = "org.apache.pekko.actor.LocalActorRefProvider.Deserialization";

/// System extension for serializing and deserializing typed [`ActorRef`] values.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorRefResolver`
/// (`ActorRefResolver.scala:20-93`).
pub struct ActorRefResolver {
  system: WeakActorSystem,
  address: Address,
  event_stream: Option<EventStream>,
}

impl Extension for ActorRefResolver {}

impl ActorRefResolver {
  /// Returns the [`ActorRefResolver`] extension for `system`.
  ///
  /// Mirrors `ActorRefResolver.get(system)` (`ActorRefResolver.scala:21`).
  ///
  /// # Panics
  ///
  /// Panics when the extension cannot be registered on `system`.
  pub fn get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Arc<Self> {
    let classic = system.classic_system();
    let stream = classic.event_stream();
    classic
      .downgrade()
      .register_typed_extension_with(&ActorRefResolverId, move |s| {
        Ok(Self::create_with_stream(s, Some(stream.clone())))
      })
      .unwrap_or_else(|error| panic!("{error}"))
  }

  pub(crate) fn for_system(system: &WeakActorSystem) -> Arc<Self> {
    system
      .register_typed_extension_with(&ActorRefResolverId, |s| Ok(Self::create_with_stream(s, None)))
      .unwrap_or_else(|error| panic!("{error}"))
  }

  pub(super) fn create_with_stream(system: &WeakActorSystem, event_stream: Option<EventStream>) -> Self {
    let address = system.dead_letters().path().root().address().clone();
    Self { system: system.clone(), address, event_stream }
  }

  /// Produces the full serialization string for `reference`, including its uid
  /// fragment when non-zero, replacing the root address with this system's
  /// address unless the path already carries a host.
  ///
  /// Mirrors `ActorRefResolver.toSerializationFormat`
  /// (`ActorRefResolver.scala:61-85`).
  ///
  /// # Panics
  ///
  /// Panics when `reference` is backed by an actor cell belonging to a
  /// different actor system, matching Pekko's `IllegalArgumentException`.
  #[must_use]
  pub fn to_serialization_format<T>(&self, reference: &ActorRef<T>) -> String {
    if let Some(classic) = reference.classic_ref() {
      if let Some(origin_address) = self.system.foreign_cell_origin_address(&classic) {
        panic!(
          "ActorRefResolver for ActorSystem [{}] shouldn't be used for serialization of ActorRef that originates from another ActorSystem [{}]. Use the ActorRefResolver for that system instead.",
          AddressDisplay::new(&self.address),
          AddressDisplay::new(&origin_address),
        );
      }
    }
    let base = reference.path().to_string_with_address(&self.address);
    let uid = reference.uid();
    if uid == 0 {
      base
    } else {
      format!("{base}#{uid}")
    }
  }

  /// Resolves a serialized actor reference string produced by
  /// [`to_serialization_format`](Self::to_serialization_format) back to a typed
  /// [`ActorRef`].
  ///
  /// Mirrors `ActorRefResolver.resolveActorRef`
  /// (`ActorRefResolver.scala:87-93`). Unknown, malformed, foreign, or
  /// uid-mismatched paths resolve to this system's dead letters.
  #[must_use]
  pub fn resolve_actor_ref<T: Send + 'static>(&self, serialized_actor_ref: &str) -> ActorRef<T> {
    let resolved = self.resolve_classic(serialized_actor_ref);
    ActorRef::new(Arc::new(ClassicRef::new(resolved, self.system.dead_letters())))
  }

  fn log_invalid_path(&self, serialized_actor_ref: &str) {
    let Some(stream) = &self.event_stream else {
      return;
    };
    if !stream.logging_filter().is_debug_enabled(None, DESER_LOGGER) {
      return;
    }
    let message =
      format!("Resolve (deserialization) of unknown (invalid) path [{serialized_actor_ref}], using deadLetters.");
    let event = Debug::new(String::from(DESER_LOGGER), 0, &message).with_logger_name(String::from(DESER_LOGGER));
    stream.publish(event);
  }

  fn resolve_classic(&self, serialized_actor_ref: &str) -> ClassicActorRef {
    let (path_part, expected_uid) = match serialized_actor_ref.split_once('#') {
      | Some((path, fragment)) => match ActorPathUid::parse(fragment) {
        | Some(uid) => (path, Some(uid.get())),
        | None => {
          self.log_invalid_path(serialized_actor_ref);
          return self.system.dead_letters();
        },
      },
      | None => (serialized_actor_ref, None),
    };
    let Some(path) = ActorPath::from_string(path_part) else {
      self.log_invalid_path(serialized_actor_ref);
      return self.system.dead_letters();
    };
    let resolved = self.system.resolve_actor_ref(&path);
    if let Some(uid) = expected_uid {
      if uid != 0 && resolved.uid() != uid {
        return self.system.dead_letters();
      }
    }
    resolved
  }
}
