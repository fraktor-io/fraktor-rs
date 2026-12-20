// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The run-time class of an event, used as an event stream channel.

use core::any;
use core::any::TypeId;
use core::fmt;
use core::hash::{Hash, Hasher};

#[cfg(test)]
#[path = "event_class_test.rs"]
mod tests;

/// The run-time class of an event.
///
/// Mirrors the `Class[_]` that `org.apache.pekko.event.EventStream` uses to
/// name a channel. Rust has no class hierarchy at run time, so the port names a
/// class by its `TypeId` and lets the stream record the subclass links. A class
/// may name a trait object. A subscription to `EventClass::of::<dyn LogEvent>()`
/// receives `Error`, `Warning`, `Info`, and `Debug`, which
/// [`EventStream::new`](crate::kernel::event::EventStream::new) declares under
/// that channel. It also receives events of any additional child type
/// explicitly declared under that channel. [`EventClass::any`] is the class
/// every other class is a subclass of, which is Pekko's `classOf[Any]`. The name
/// is kept for diagnostics only; it takes no part in equality.
#[derive(Clone, Copy)]
pub struct EventClass {
  type_id: Option<TypeId>,
  name: &'static str,
}

impl EventClass {
  /// Returns the class of `T`.
  ///
  /// `T` may be unsized, as a trait object such as `dyn LogEvent` is, so one
  /// channel can name every event type the stream declares below it.
  pub fn of<T: ?Sized + 'static>() -> Self {
    Self { type_id: Some(TypeId::of::<T>()), name: any::type_name::<T>() }
  }

  /// Returns the class `type_id` names.
  ///
  /// Used when the type is known only at run time, as for the payload an
  /// already-built `Message` carries. A `TypeId` has no type name, so the name
  /// is a fixed placeholder; it takes no part in equality.
  pub(crate) fn of_type_id(type_id: TypeId) -> Self {
    Self { type_id: Some(type_id), name: "core::any::Any" }
  }

  /// Returns the class every other class is a subclass of.
  ///
  /// Mirrors `classOf[Any]`, the channel a subscriber listens to when it wants
  /// every event of the stream.
  pub fn any() -> Self {
    Self { type_id: None, name: "core::any::Any" }
  }
}

impl PartialEq for EventClass {
  fn eq(&self, other: &Self) -> bool {
    self.type_id == other.type_id
  }
}

impl Eq for EventClass {}

impl Hash for EventClass {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.type_id.hash(state);
  }
}

impl fmt::Display for EventClass {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "EventClass({})", self.name)
  }
}

impl fmt::Debug for EventClass {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "EventClass({})", self.name)
  }
}
