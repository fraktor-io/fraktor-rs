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

//! The names and subtype relationships available to serializer factories and bindings.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};
use core::any::{Any, TypeId};

use fraktor_actor_domain::serialization::MarkerVerdict;

use crate::kernel::{
  actor::{deploy::Scope, NoSerializationVerificationNeeded},
  bytes::byte_string::ByteString,
  message::{Message, MessageCast},
  sync::{arc_dyn, Arc},
};

use super::{SerializableType, SerializationError, SerializationErrorKind};

/// How a message of a type becomes the scope of a deployment. Pekko casts with the class at run time.
type ScopeCast = fn(&Message) -> Option<Arc<dyn Scope>>;

/// The lookup of registered message types and their declared subtype hierarchy.
///
/// A Rust type can have multiple names. Its first name is canonical when a
/// manifest needs to be written. Abstract types and per-representation names
/// without a unique [`TypeId`] participate in binding resolution through their
/// registered name and declared supertypes.
#[derive(Clone, Default)]
pub struct SerializableTypes {
  named: BTreeMap<Arc<str>, SerializableType>,
  primary_names: BTreeMap<TypeId, Arc<str>>,
  parents: BTreeMap<Arc<str>, Vec<Arc<str>>>,
  scopes: BTreeMap<TypeId, ScopeCast>,
  messages: BTreeMap<TypeId, MessageCast>,
}

impl SerializableTypes {
  pub(super) const SERIALIZABLE: &'static str = "java.io.Serializable";
  pub(super) const NO_VERIFICATION_NEEDED: &'static str = "org.apache.pekko.actor.NoSerializationVerificationNeeded";
  pub(super) const BYTE_STRING_ABSTRACT: &'static str = "org.apache.pekko.util.ByteString";
  pub(super) const BYTE_STRING_1C: &'static str = "org.apache.pekko.util.ByteString$ByteString1C";
  pub(super) const BYTE_STRING_1: &'static str = "org.apache.pekko.util.ByteString$ByteString1";
  pub(super) const BYTE_STRING_2: &'static str = "org.apache.pekko.util.ByteString$ByteString2";
  pub(super) const BYTE_STRINGS: &'static str = "org.apache.pekko.util.ByteString$ByteStrings";

  /// Registers a concrete type under the given serialization name.
  ///
  /// A serializer reads a shared [`Message`]. For typed sends the registration
  /// also converts the owned value in its transport into that shared message.
  ///
  /// With [`serialize-messages`](super::SerializationSettings::with_serialize_messages), a typed actor
  /// takes what a serializer read by value. When the serializer keeps a handle on that message, the
  /// actor cannot have it and reports it as unhandled. Register such a type with
  /// [`register_cloneable`](Self::register_cloneable).
  ///
  /// Returns the type descriptor used by programmatic bindings.
  ///
  /// # Panics
  ///
  /// Panics if the name has already been registered for another Rust type or as
  /// an abstract type.
  pub fn register<T: Any + Send + Sync>(&mut self, name: &str) -> SerializableType {
    let ty = self.register_name::<T>(name);
    self.messages.entry(TypeId::of::<T>()).or_insert_with(MessageCast::of::<T>);
    ty
  }

  /// Registers a type as [`register`](Self::register) does, and lets a typed actor receive a clone of a
  /// message that others still hold.
  ///
  /// In Pekko a serializer may answer with an object that it keeps, and the actor receives that
  /// object. A typed actor here takes its message by value.
  ///
  /// Returns the type descriptor used by programmatic bindings.
  ///
  /// # Panics
  ///
  /// Panics as [`register`](Self::register) does.
  pub fn register_cloneable<T: Any + Clone + Send + Sync>(&mut self, name: &str) -> SerializableType {
    let ty = self.register::<T>(name);
    self.messages.insert(TypeId::of::<T>(), MessageCast::copying::<T>());
    ty
  }

  /// Returns the conversion only for a registered, shareable message type.
  pub(super) fn message_cast(&self, id: TypeId) -> Option<MessageCast> {
    self.messages.get(&id).copied()
  }

  fn register_name<T: Any>(&mut self, name: &str) -> SerializableType {
    let type_id = TypeId::of::<T>();
    if let Some(existing) = self.named.get(name) {
      assert_eq!(existing.type_id, Some(type_id), "serialization name [{name}] belongs to another type");
      return existing.clone();
    }
    let name = Arc::<str>::from(name);
    let ty = SerializableType { type_id: Some(type_id), name: Arc::clone(&name) };
    self.primary_names.entry(type_id).or_insert_with(|| Arc::clone(&name));
    self.named.insert(name, ty.clone());
    ty
  }

  /// Registers a type that is the scope of a deployment, so that a deployment with this scope can be read from the
  /// wire.
  ///
  /// Pekko casts what a serializer answers with to `Scope` (`DaemonMsgCreateSerializer.scala:154-168`). A Rust type
  /// says here that it is one. Whoever binds a serializer to a scope of their own registers it with this method.
  ///
  /// Returns the type descriptor used by programmatic bindings.
  ///
  /// # Panics
  ///
  /// Panics as [`register`](Self::register) does.
  pub fn register_scope<T: Scope + Clone>(&mut self, name: &str) -> SerializableType {
    let ty = self.register_cloneable::<T>(name);
    self.scopes.insert(TypeId::of::<T>(), |message| {
      let scope = message.downcast_ref::<T>()?.clone();
      Some(arc_dyn(scope, |scope| scope))
    });
    ty
  }

  /// Registers a type that is never verified for serializability.
  ///
  /// The type becomes a subtype of
  /// `org.apache.pekko.actor.NoSerializationVerificationNeeded`, as a class that
  /// mixes in the marker is one in Pekko.
  ///
  /// Returns the type descriptor used by programmatic bindings. Registering the
  /// type again under the same name changes nothing.
  ///
  /// # Errors
  ///
  /// Returns an error of the kind [`SerializationErrorKind::IllegalArgument`],
  /// and registers nothing, when `name` belongs to another type, to an abstract
  /// type or to the marker itself, when the name of the marker belongs to a
  /// concrete type, or when the marker is declared as a subtype of `T`.
  pub fn register_no_verification<T: NoSerializationVerificationNeeded>(
    &mut self,
    name: &str,
  ) -> Result<SerializableType, SerializationError> {
    if let Some(conflict) = self.marker_conflict(TypeId::of::<T>(), name) {
      return Err(SerializationError::new(SerializationErrorKind::IllegalArgument, conflict));
    }
    let ty = self.register_name::<T>(name);
    self.register_abstract(Self::NO_VERIFICATION_NEEDED);
    self.declare_subclass(name, Self::NO_VERIFICATION_NEEDED);
    Ok(ty)
  }

  /// Returns why the concrete type `type_id` cannot get the marker under `name`, if it cannot.
  ///
  /// [`MarkerVerdict`] decides on what the registry tells of the two names.
  fn marker_conflict(&self, type_id: TypeId, name: &str) -> Option<String> {
    let marker_name = Self::NO_VERIFICATION_NEEDED;
    let marker = self.by_name(marker_name);
    let marked = SerializableType { type_id: Some(type_id), name: Arc::from(name) };
    let verdict = MarkerVerdict::decide(
      name == marker_name,
      self.by_name(name).map(|existing| existing.type_id == marked.type_id),
      marker.map(|marker| marker.type_id.is_none()),
      marker.is_some_and(|marker| self.is_assignable_from(&marked, marker)),
    );
    match verdict {
      | MarkerVerdict::Register => None,
      | MarkerVerdict::MarkerName => Some(format!("serialization name [{name}] belongs to the marker")),
      | MarkerVerdict::TakenName => Some(format!("serialization name [{name}] belongs to another type")),
      | MarkerVerdict::ConcreteMarker => Some(format!("serialization name [{marker_name}] belongs to a concrete type")),
      | MarkerVerdict::Cycle => {
        Some(format!("inheritance cycle detected: [{name}] cannot inherit from [{marker_name}]"))
      },
    }
  }

  /// The scope that a message is. `None` when its type was not registered with
  /// [`register_scope`](Self::register_scope).
  pub fn scope_of(&self, message: &Message) -> Option<Arc<dyn Scope>> {
    self.scopes.get(&message.payload_type_id()).and_then(|cast| cast(message))
  }

  /// Registers a named type without a concrete [`TypeId`], such as an abstract
  /// base class, trait, or representation-specific runtime class.
  ///
  /// # Panics
  ///
  /// Panics if the name has already been registered for a concrete Rust type.
  pub fn register_abstract(&mut self, name: &str) -> SerializableType {
    if let Some(existing) = self.named.get(name) {
      assert!(existing.type_id.is_none(), "serialization name [{name}] belongs to a concrete type");
      return existing.clone();
    }
    let name = Arc::<str>::from(name);
    let ty = SerializableType { type_id: None, name: Arc::clone(&name) };
    self.named.insert(name, ty.clone());
    ty
  }

  /// Declares that `child` is a subtype of `parent` for binding resolution.
  ///
  /// Subtype relationships are transitive. Re-declaring an existing direct edge
  /// is a no-op.
  ///
  /// # Panics
  ///
  /// Panics if either type name is not registered or if the declaration would
  /// introduce a cycle.
  pub fn declare_subclass(&mut self, child: &str, parent: &str) {
    let child_ty = self
      .named
      .get(child)
      .cloned()
      .unwrap_or_else(|| panic!("subclass [{child}] must be registered before declaring inheritance"));
    let parent_ty = self
      .named
      .get(parent)
      .cloned()
      .unwrap_or_else(|| panic!("superclass [{parent}] must be registered before declaring inheritance"));
    assert!(
      !self.is_assignable_from(&child_ty, &parent_ty),
      "inheritance cycle detected: [{child}] cannot inherit from [{parent}]"
    );
    let entry = self.parents.entry(Arc::clone(&child_ty.name)).or_default();
    if !entry.iter().any(|existing| existing == &parent_ty.name) {
      entry.push(parent_ty.name);
    }
  }

  /// Returns whether a value of type `child` is assignable to `parent`.
  ///
  /// Matches Pekko's `parent.isAssignableFrom(child)`: returns `true` when both
  /// descriptors name the same type, alias the same concrete [`TypeId`], or
  /// `child` inherits from `parent` directly or transitively.
  pub fn is_assignable_from(&self, parent: &SerializableType, child: &SerializableType) -> bool {
    if parent.name == child.name {
      return true;
    }
    if parent.type_id.is_some() && parent.type_id == child.type_id {
      return true;
    }
    let mut visited = BTreeSet::new();
    let mut stack = Vec::new();
    stack.push(Arc::clone(&child.name));
    if let Some(child_type_id) = child.type_id {
      for ty in self.named.values() {
        if ty.type_id == Some(child_type_id) && ty.name != child.name {
          stack.push(Arc::clone(&ty.name));
        }
      }
    }
    while let Some(current) = stack.pop() {
      if !visited.insert(Arc::clone(&current)) {
        continue;
      }
      if let Some(direct_parents) = self.parents.get(&current) {
        for direct in direct_parents {
          if direct == &parent.name {
            return true;
          }
          if parent.type_id.is_some() && self.named.get(direct).and_then(|ty| ty.type_id) == parent.type_id {
            return true;
          }
          stack.push(Arc::clone(direct));
        }
      }
    }
    false
  }

  /// Whether the type is declared as a subtype of `NoSerializationVerificationNeeded`.
  pub(super) fn needs_no_verification(&self, ty: &SerializableType) -> bool {
    self.by_name(Self::NO_VERIFICATION_NEEDED).is_some_and(|marker| self.is_assignable_from(marker, ty))
  }

  /// Returns the canonical descriptor for a concrete Rust type.
  pub fn by_type_id(&self, type_id: TypeId) -> Option<&SerializableType> {
    self.primary_names.get(&type_id).and_then(|name| self.named.get(name))
  }

  /// Returns the descriptor for a registered name, including aliases.
  pub fn by_name(&self, name: &str) -> Option<&SerializableType> {
    self.named.get(name)
  }

  pub(super) fn set_primary_name<T: Any>(&mut self, name: &str) {
    let ty = self.named.get(name).unwrap_or_else(|| panic!("serialization name [{name}] is not registered"));
    self.primary_names.insert(TypeId::of::<T>(), Arc::clone(&ty.name));
  }

  /// Resolves the runtime type descriptor for a message payload.
  ///
  /// For [`ByteString`], derives the upstream Pekko representation class name
  /// (`ByteString1C`, `ByteString1`, `ByteString2`, or `ByteStrings`) so
  /// per-representation bindings and abstract-class fallback match Pekko.
  /// Returns `None` for a payload whose type is not registered.
  pub fn for_message(&self, message: &Message) -> Option<&SerializableType> {
    if let Some(ty) =
      message.downcast_ref::<ByteString>().and_then(|bytes| self.by_name(Self::byte_string_class_name(bytes)))
    {
      return Some(ty);
    }
    self.by_type_id(message.payload_type_id())
  }

  fn byte_string_class_name(value: &ByteString) -> &'static str {
    match value.chunk_count() {
      | 0 => Self::BYTE_STRING_1C,
      | 1 if value.is_compact() => Self::BYTE_STRING_1C,
      | 1 => Self::BYTE_STRING_1,
      | 2 => Self::BYTE_STRING_2,
      | _ => Self::BYTE_STRINGS,
    }
  }
}
