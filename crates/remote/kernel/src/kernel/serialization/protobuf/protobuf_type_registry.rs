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

//! The Protobuf types of an actor system, and the names that may be read.

use alloc::{collections::BTreeSet, string::String, vec::Vec};
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::{
  actor::setup::Setup,
  serialization::{SerializableType, SerializableTypes},
};

use super::protobuf_type::ProtobufType;

/// Names the Protobuf message types that [`ProtobufSerializer`](super::ProtobufSerializer) writes and
/// reads.
///
/// Pekko loads the class that a manifest names and calls its `parseFrom` by reflection
/// (`ProtobufSerializer.scala:41-73`). Here a program registers each type with its functions, and
/// gives the registry to the setup of its actor system. A type that is registered can be written. It
/// can be read only when it is allowed: by `serialization-bindings`, or by
/// `pekko.serialization.protobuf.allowed-classes`, with its own name or with that of a direct parent.
/// The kernel reads no configuration file: `ProtobufTypeRegistryConfigExt::from_config` in the
/// `fraktor-remote` crate starts a registry with the configured list, and
/// [`with_allowed_classes`](Self::with_allowed_classes) sets the list in the program.
///
/// ```
/// # use fraktor_remote_testkit as _;
/// use core::str::Utf8Error;
///
/// use fraktor_remote_kernel::kernel::serialization::protobuf::ProtobufTypeRegistry;
///
/// struct Greeting(String);
///
/// let registry = ProtobufTypeRegistry::default().with_type(
///   "com.example.Greeting",
///   &[ProtobufTypeRegistry::GENERATED_MESSAGE],
///   |greeting: &Greeting| Ok::<_, Utf8Error>(greeting.0.as_bytes().to_vec()),
///   |bytes| core::str::from_utf8(bytes).map(|text| Greeting(text.to_owned())),
/// );
/// ```
///
/// A parser returns the type that it is registered for. Pekko finds out at run time that one does not
/// (`ProtobufSerializer.scala:48-51`); here it does not compile:
///
/// ```compile_fail,E0271
/// use core::convert::Infallible;
///
/// use fraktor_remote_kernel::kernel::serialization::protobuf::ProtobufTypeRegistry;
///
/// struct Greeting;
///
/// let registry = ProtobufTypeRegistry::default().with_type::<Greeting, Infallible, Infallible>(
///   "com.example.Greeting",
///   &[],
///   |_| Ok(Vec::new()),
///   |_| Ok::<String, Infallible>(String::new()),
/// );
/// ```
#[derive(Debug, Clone)]
pub struct ProtobufTypeRegistry {
  types: Vec<ProtobufType>,
  allowed_classes: BTreeSet<String>,
}

impl ProtobufTypeRegistry {
  // The bindings to `proto` (`remote/src/main/resources/reference.conf:37-46`).
  const BOUND_CLASSES: [&'static str; 3] =
    [Self::GENERATED_MESSAGE, "com.google.protobuf.GeneratedMessage", "scalapb.GeneratedMessage"];
  /// The default of `pekko.serialization.protobuf.allowed-classes`
  /// (`actor/src/main/resources/reference.conf:913-928`).
  pub const DEFAULT_ALLOWED_CLASSES: [&'static str; 4] = [
    "com.google.protobuf.GeneratedMessage",
    "com.google.protobuf.GeneratedMessageV3",
    "scalapb.GeneratedMessageCompanion",
    Self::GENERATED_MESSAGE,
  ];
  /// The parent of every generated message. It is bound to the serializer and allowed by default.
  /// `SerializationSettings::with_binding` replaces the binding, or removes it with the alias `"none"`.
  pub const GENERATED_MESSAGE: &'static str = "org.apache.pekko.protobufv3.internal.GeneratedMessage";

  /// Registers `T` as the class `name`, whose superclass and interfaces are `parents`.
  ///
  /// `name` is the manifest of its messages, so both ends of a connection need the same one. A type
  /// with several names is written with the first one. A `name` that is registered already gets the new
  /// type.
  ///
  /// The start of an actor system panics when another setup gives `name` to another type, or when
  /// `parents` makes a cycle.
  #[must_use]
  pub fn with_type<T, W, P>(
    mut self,
    name: &str,
    parents: &[&str],
    write: impl Fn(&T) -> Result<Vec<u8>, W> + Send + Sync + 'static,
    parse: impl Fn(&[u8]) -> Result<T, P> + Send + Sync + 'static,
  ) -> Self
  where
    T: Any + Send + Sync,
    W: fmt::Display,
    P: fmt::Display,
  {
    let registered = ProtobufType::new(name, parents, write, parse);
    match self.types.iter_mut().find(|existing| existing.name() == name) {
      | Some(existing) => *existing = registered,
      | None => self.types.push(registered),
    }
    self
  }

  /// Replaces `pekko.serialization.protobuf.allowed-classes`.
  ///
  /// Each name allows the class itself and the classes that have it as a direct parent.
  #[must_use]
  pub fn with_allowed_classes<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Self {
    self.allowed_classes = names.into_iter().map(String::from).collect();
    self
  }

  /// Names the types in `types`, and returns those that are bound to the serializer by default.
  pub(in crate::kernel::serialization) fn register_in(&self, types: &mut SerializableTypes) -> Vec<SerializableType> {
    let bound = Self::BOUND_CLASSES.map(|name| types.register_abstract(name));
    for registered in &self.types {
      registered.register_in(types);
    }
    // A parent may be a message type that is registered after its subclass.
    for registered in &self.types {
      registered.declare_parents_in(types);
    }
    bound.into()
  }

  /// Returns whether `name` is on the allow list.
  pub(super) fn is_allowed_name(&self, name: &str) -> bool {
    self.allowed_classes.contains(name)
  }

  pub(super) fn types(&self) -> &[ProtobufType] {
    &self.types
  }
}

impl Default for ProtobufTypeRegistry {
  /// No types, and the default allow list.
  fn default() -> Self {
    Self { types: Vec::new(), allowed_classes: BTreeSet::new() }.with_allowed_classes(Self::DEFAULT_ALLOWED_CLASSES)
  }
}

impl Setup for ProtobufTypeRegistry {}
