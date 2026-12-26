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

//! The failure types that an actor system can send and rebuild.

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec::Vec,
};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::{
  actor::{error::ActorInitializationError, setup::Setup, supervision::ActorError},
  message::Message,
  routing::{AskTimeoutException, TimeoutException},
  serialization::SerializableTypes,
  sync::Arc,
};

use super::{super::ThrowableNotSerializableException, throwable_class::ThrowableClass, throwable_type::ThrowableType};

/// Names the failure types that cross the wire with their own type.
///
/// Pekko loads the class that a failure names and calls one of its constructors by reflection
/// (`ThrowableSupport.scala:72-104`). Here a program registers each type with its class name and its
/// constructors, and gives the registry to the setup of its actor system. As in Pekko that is not
/// enough: the type also needs a serializer, by a binding of its name or of a parent to `pekko-misc`
/// (`remote/src/main/resources/reference.conf:106-111`). Every other failure arrives as a
/// [`ThrowableNotSerializableException`] with the text and the class name of the original.
///
/// The text of a failure is its `Display`, and its cause is its [`source`](Error::source). A Rust error
/// has no stack trace, so none is written, and one that arrives is not kept.
///
/// A type that is bound to a serializer of its own is registered too, so that it can be the cause of
/// another failure or the content of a `Status` or a `StatusReply`.
///
/// ```
/// use core::fmt;
///
/// use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, serialization::SerializationSettings};
/// use fraktor_remote_kernel::kernel::serialization::throwable::ThrowableTypeRegistry;
///
/// #[derive(Debug, Clone)]
/// struct OutOfStockError(String);
///
/// impl fmt::Display for OutOfStockError {
///   fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
///     formatter.write_str(&self.0)
///   }
/// }
///
/// impl core::error::Error for OutOfStockError {}
///
/// let registry = ThrowableTypeRegistry::default().with_type("com.example.OutOfStock", &[], OutOfStockError);
/// let bindings = SerializationSettings::default().with_binding("com.example.OutOfStock", "pekko-misc");
/// let setup = ActorSystemSetup::empty().with_setup(registry).with_setup(bindings);
/// ```
#[derive(Clone)]
pub struct ThrowableTypeRegistry {
  classes: Vec<Arc<dyn ThrowableClass>>,
}

impl ThrowableTypeRegistry {
  const NOT_SERIALIZABLE: &'static str = "org.apache.pekko.remote.serialization.ThrowableNotSerializableException";
  const TIMEOUT: &'static str = "java.util.concurrent.TimeoutException";

  /// Registers `T` as the class `name`, whose superclass and interfaces are `parents`. `from_text` is
  /// its constructor.
  ///
  /// `name` is written to the wire, so both ends of a connection need the same one. A `name` that is
  /// registered already gets the new type.
  ///
  /// A failure of this type that arrives with a cause cannot be rebuilt, and is replaced
  /// (`ThrowableSupport.scala:91-103`).
  ///
  /// The start of an actor system panics when another setup gives `name` to another type, or when
  /// `parents` makes a cycle.
  #[must_use]
  pub fn with_type<T: Error + Clone + Send + Sync + 'static>(
    self,
    name: &str,
    parents: &[&str],
    from_text: fn(String) -> T,
  ) -> Self {
    self.with_class(name, parents, Some(from_text), None)
  }

  /// Registers `T` as [`with_type`](Self::with_type) does, with a second constructor for a failure that
  /// arrives with a cause.
  #[must_use]
  pub fn with_caused_type<T: Error + Clone + Send + Sync + 'static>(
    self,
    name: &str,
    parents: &[&str],
    from_text: fn(String) -> T,
    from_text_and_cause: fn(String, ActorError) -> T,
  ) -> Self {
    self.with_class(name, parents, Some(from_text), Some(from_text_and_cause))
  }

  fn with_class<T: Error + Clone + Send + Sync + 'static>(
    mut self,
    name: &str,
    parents: &[&str],
    from_text: Option<fn(String) -> T>,
    from_text_and_cause: Option<fn(String, ActorError) -> T>,
  ) -> Self {
    let parents = parents.iter().map(ToString::to_string).collect();
    let class = ThrowableType { name: name.to_string(), parents, from_text, from_text_and_cause };
    let class: Arc<dyn ThrowableClass> = Arc::from(Box::new(class) as Box<dyn ThrowableClass>);
    match self.classes.iter_mut().find(|existing| existing.name() == name) {
      | Some(existing) => *existing = class,
      | None => self.classes.push(class),
    }
    self
  }

  /// Names the types in `types`.
  pub(in crate::kernel::serialization) fn register_in(&self, types: &mut SerializableTypes) {
    for class in &self.classes {
      class.register_in(types);
    }
    // A parent may be a type that is registered after its subclass.
    for class in &self.classes {
      class.declare_parents_in(types);
    }
  }

  pub(super) fn by_name(&self, name: &str) -> Option<&dyn ThrowableClass> {
    self.classes.iter().map(Arc::as_ref).find(|class| class.name() == name)
  }

  pub(super) fn class_of(&self, message: &Message) -> Option<&dyn ThrowableClass> {
    self.classes.iter().map(Arc::as_ref).find(|class| class.view(message).is_some())
  }

  /// Returns the message that `convert` makes of the failure, and the name of its class.
  pub(super) fn find(&self, convert: impl Fn(&dyn ThrowableClass) -> Option<Message>) -> Option<(Message, &str)> {
    self.classes.iter().find_map(|class| convert(class.as_ref()).map(|message| (message, class.name())))
  }
}

impl Default for ThrowableTypeRegistry {
  /// The failures of `remote/src/main/resources/reference.conf:65-71` that the workspace can rebuild,
  /// and `AskTimeoutException`, which extends one of them.
  fn default() -> Self {
    // Neither of the first two has a constructor for a text (`Actor.scala:195`,
    // `ThrowableNotSerializableException.scala:22-29`): their own manifests bring them back.
    Self { classes: Vec::new() }
      .with_class::<ThrowableNotSerializableException>(Self::NOT_SERIALIZABLE, &[], None, None)
      .with_class::<ActorInitializationError>("org.apache.pekko.actor.ActorInitializationException", &[], None, None)
      .with_type(Self::TIMEOUT, &[], TimeoutException::new)
      .with_type("org.apache.pekko.pattern.AskTimeoutException", &[Self::TIMEOUT], AskTimeoutException::new)
  }
}

impl fmt::Debug for ThrowableTypeRegistry {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_list().entries(self.classes.iter().map(|class| class.name())).finish()
  }
}

impl Setup for ThrowableTypeRegistry {}
