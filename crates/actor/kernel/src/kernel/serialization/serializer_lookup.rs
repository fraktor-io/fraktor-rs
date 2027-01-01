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

//! The search for the serializer of a type, and its answers so far.

mod disabled_java_serializer;

pub(super) use disabled_java_serializer::DisabledJavaSerializer;

use alloc::{
  collections::{btree_map::Entry, BTreeMap},
  format,
  string::String,
  vec::Vec,
};
use core::any::TypeId;

use fraktor_actor_domain::serialization::{BindingCandidates, BindingChoice, SerializerWarnings, VerificationVerdict};
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::{
  actor::logging::{LogLevel, LogMarker, LogPublisher},
  drop_one_by_one::DropOneByOne,
  sync::{Arc, LockCell, SpinLockFactory},
};

use super::{
  SerializableType, SerializableTypes, Serialization, SerializationError, SerializationErrorKind,
  SerializationSettings, Serializer,
};

/// A type and the serializer that is bound to it.
pub(super) type Binding = (SerializableType, Arc<dyn Serializer>);
/// Bindings in the order of the search.
pub(super) type Bindings = DropOneByOne<Vec<Binding>>;
/// The answers by the identity and the name of the type.
type Answers = DropOneByOne<BTreeMap<(Option<TypeId>, Arc<str>), Arc<dyn Serializer>>>;

const PEKKO_PREFIX: &str = "org.apache.pekko.";
const JAVA_LANG_PREFIX: &str = "java.lang.";

const SEVERAL_SERIALIZERS: &str = "Multiple serializers found for [{}], choosing first of: [{}]";
const JAVA_USAGE: &str = "Using the Java serializer for class [{}] which is not recommended because of performance \
                          implications. Use another serializer or disable this warning using the setting \
                          'pekko.actor.warn-about-java-serializer-usage'";
const NOT_BY_PEKKO: &str = "Using serializer [{}] for message [{}]. Note that this serializer is not implemented by \
                            Apache Pekko. It's not recommended to replace serializers for messages provided by Apache \
                            Pekko.";

/// Pekko's `bindings` and `serializerMap` (`Serialization.scala:304-370`, `:528-529`).
pub(super) struct SerializerLookup {
  bindings: Bindings,
  answers: LockCell<Answers>,
  warnings: SerializerWarnings,
  log: LogPublisher,
}

impl SerializerLookup {
  /// Takes the bindings in their order, and warns of each that Pekko did not implement.
  pub(super) fn new(bindings: Bindings, settings: &SerializationSettings, log: LogPublisher) -> Self {
    // A type that is bound twice keeps the later one, as in Pekko, whose map takes them in this order.
    let mut answers = Answers::default();
    answers.extend(bindings.iter().map(|(ty, serializer)| (Self::key(ty), Arc::clone(serializer))));
    let warnings = SerializerWarnings::new(
      settings.warn_about_java_serializer_usage,
      settings.warn_on_no_serialization_verification,
    );
    let answers = LockCell::new(SpinLockFactory.new_lock(), "SerializerLookup::answers", answers);
    let lookup = Self { bindings, answers, warnings, log };
    for (ty, serializer) in lookup.bindings() {
      lookup.warn_of_foreign(ty.name(), serializer.as_ref());
    }
    lookup
  }

  pub(super) fn bindings(&self) -> &[Binding] {
    &self.bindings
  }

  /// Returns the serializer of the type. The first lookup that has an answer decides for the later
  /// ones, and only that one logs it.
  pub(super) fn find(
    &self,
    types: &SerializableTypes,
    ty: &SerializableType,
  ) -> Result<Arc<dyn Serializer>, SerializationError> {
    let key = Self::key(ty);
    if let Some(known) = self.answers.with(|answers| answers.get(&key).cloned()) {
      return Ok(known);
    }
    let chosen = self.choose(types, ty)?;
    let earlier = self.answers.with(|answers| match answers.entry(key) {
      | Entry::Occupied(answer) => Some(Arc::clone(answer.get())),
      | Entry::Vacant(place) => {
        place.insert(Arc::clone(&chosen));
        None
      },
    });
    if let Some(earlier) = earlier {
      return Ok(earlier);
    }
    self.report(types, ty, chosen.as_ref());
    Ok(chosen)
  }

  fn choose(
    &self,
    types: &SerializableTypes,
    ty: &SerializableType,
  ) -> Result<Arc<dyn Serializer>, SerializationError> {
    let all: Vec<&Binding> = self.bindings.iter().filter(|(bound, _)| types.is_assignable_from(bound, ty)).collect();
    let not_java: Vec<&Binding> =
      all.iter().copied().filter(|(_, serializer)| !DisabledJavaSerializer::is_java(serializer.as_ref())).collect();
    let chosen = match BindingChoice::decide(Self::candidates(types, &all), Self::candidates(types, &not_java)) {
      | BindingChoice::NoBinding => return Err(Serialization::unbound(ty.name())),
      | BindingChoice::OnlyJava => {
        return Err(SerializationError::new(
          SerializationErrorKind::NotSerializable,
          format!("More than one JavaSerializer configured for class [{}]", ty.name()),
        ))
      },
      | BindingChoice::First => all[0],
      | BindingChoice::FirstNotJava => not_java[0],
      | BindingChoice::FirstNotJavaOfSeveral => {
        let names: Vec<&str> = not_java.iter().map(|(_, serializer)| serializer.class_name()).collect();
        let names: String = names.join(", ");
        self.log.warning_with_marker(LogMarker::security(), SEVERAL_SERIALIZERS, &[ty.name(), &names]);
        not_java[0]
      },
    };
    Ok(Arc::clone(&chosen.1))
  }

  fn candidates(types: &SerializableTypes, found: &[&Binding]) -> BindingCandidates {
    let is_first_of = |fits: fn(&SerializableTypes, &Binding, &Binding) -> bool| {
      found.first().is_some_and(|first| found.iter().all(|other| fits(types, first, other)))
    };
    BindingCandidates::of(
      found.len(),
      is_first_of(|types, first, other| types.is_assignable_from(&other.0, &first.0)),
      is_first_of(|_, first, other| Arc::ptr_eq(&other.1, &first.1)),
    )
  }

  fn report(&self, types: &SerializableTypes, ty: &SerializableType, serializer: &dyn Serializer) {
    let name = ty.name();
    if self.is_java_due(types, ty, serializer) {
      self.log.warning_with_marker(LogMarker::security(), JAVA_USAGE, &[name]);
    }
    if !self.warn_of_foreign(name, serializer) {
      self.log.log(LogLevel::Debug, "Using serializer [{}] for message [{}]", &[serializer.class_name(), name]);
    }
  }

  /// Decides whether a system that verifies its messages writes one of the type with its serializer.
  pub(super) fn verification(
    &self,
    types: &SerializableTypes,
    ty: &SerializableType,
    serializer: &dyn Serializer,
  ) -> VerificationVerdict {
    let disabled_java = DisabledJavaSerializer::is_java(serializer);
    VerificationVerdict::of_serializer(disabled_java, self.is_java_due(types, ty, serializer))
  }

  fn is_java_due(&self, types: &SerializableTypes, ty: &SerializableType, serializer: &dyn Serializer) -> bool {
    let name = ty.name();
    let exempt_name = name.starts_with(PEKKO_PREFIX) || name.starts_with(JAVA_LANG_PREFIX);
    let java = DisabledJavaSerializer::is_java(serializer);
    self.warnings.is_java_due(java, exempt_name, types.needs_no_verification(ty))
  }

  fn warn_of_foreign(&self, name: &str, serializer: &dyn Serializer) -> bool {
    let class_name = serializer.class_name();
    let due = SerializerWarnings::is_foreign_due(name.starts_with(PEKKO_PREFIX), class_name.starts_with(PEKKO_PREFIX));
    if due {
      self.log.log(LogLevel::Warning, NOT_BY_PEKKO, &[class_name, name]);
    }
    due
  }

  fn key(ty: &SerializableType) -> (Option<TypeId>, Arc<str>) {
    (ty.type_id, Arc::clone(&ty.name))
  }
}
