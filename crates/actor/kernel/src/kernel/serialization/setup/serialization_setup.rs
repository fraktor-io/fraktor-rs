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

//! Programmatic serialization configuration for an actor system.

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec, vec::Vec};
use core::fmt;

use crate::kernel::{
  actor::setup::{ActorSystemSetup, Setup},
  drop_one_by_one::DropOneByOne,
  sync::Arc,
};

use super::{super::Serializer, SerializerDetails, SerializerFactoryContext};

type DetailsFactory = dyn Fn(&mut SerializerFactoryContext<'_>) -> Vec<SerializerDetails> + Send + Sync;
type NamedFactory = dyn Fn(&mut SerializerFactoryContext<'_>) -> Arc<dyn Serializer> + Send + Sync;

/// Supplies serializer instances and named factories when the actor system starts.
///
/// The last owner of the setup drops these functions. Each goes by itself, also when another one takes its
/// place, and a panic of its `Drop` stays inside. Pekko leaves its function to the garbage collector, which
/// fails nobody (`SerializationSetup.scala:45-46`).
#[derive(Clone)]
pub struct SerializationSetup {
  /// The function of each setup that this one combines, in the order in which they run.
  create: DropOneByOne<Vec<Arc<DetailsFactory>>>,
  factories: DropOneByOne<BTreeMap<String, Arc<NamedFactory>>>,
}

impl SerializationSetup {
  /// Supplies a function that declares types and returns serializers and their bindings.
  pub fn new(
    create: impl Fn(&mut SerializerFactoryContext<'_>) -> Vec<SerializerDetails> + Send + Sync + 'static,
  ) -> Self {
    let create = Arc::from(Box::new(create) as Box<DetailsFactory>);
    Self { create: DropOneByOne(vec![create]), factories: DropOneByOne::default() }
  }

  /// Registers a factory under the name used by a serializer setting.
  pub fn with_named_factory(
    mut self,
    name: &str,
    create: impl Fn(&mut SerializerFactoryContext<'_>) -> Arc<dyn Serializer> + Send + Sync + 'static,
  ) -> Self {
    self.insert(String::from(name), Arc::from(Box::new(create) as Box<NamedFactory>));
    self
  }

  /// Registers `create` under `name`, and drops the factory that it replaces by itself.
  fn insert(&mut self, name: String, create: Arc<NamedFactory>) {
    drop(DropOneByOne(self.factories.insert(name, create)));
  }

  /// Combines `self` with `later`, running `self`'s factory before `later`'s
  /// and letting `later`'s named factories override `self`'s on key collisions.
  ///
  /// A type that both bind keeps the serializer of `self`, as one that the settings bind keeps theirs. Subtypes
  /// without a binding of their own take the one of `later` (`Serialization.scala:514-529`).
  #[must_use]
  pub fn then(self, later: Self) -> Self {
    let mut combined = self;
    combined.create.extend(later.create);
    for (name, create) in later.factories {
      combined.insert(name, create);
    }
    combined
  }

  /// Runs the functions of the setup, and returns the serializers with their bindings.
  pub(in super::super) fn create(&self, cx: &mut SerializerFactoryContext<'_>) -> DropOneByOne<Vec<SerializerDetails>> {
    // A function may panic, and the serializers of the functions before it then go while that panic unwinds.
    let mut details = DropOneByOne::<Vec<SerializerDetails>>::default();
    for create in self.create.iter() {
      details.extend(create(cx));
    }
    details
  }

  /// Returns the factory that is registered under `name`.
  pub(in super::super) fn named_factory(&self, name: &str) -> Option<&Arc<NamedFactory>> {
    self.factories.get(name)
  }

  /// Installs this setup ahead of any [`SerializationSetup`] already in `setup`,
  /// keeping both sets of serializer details and named factories.
  #[must_use]
  pub fn prepend_to(self, setup: ActorSystemSetup) -> ActorSystemSetup {
    let merged = match setup.get::<Self>().cloned() {
      | Some(existing) => self.then(existing),
      | None => self,
    };
    setup.with_setup(merged)
  }
}

impl Setup for SerializationSetup {}

impl fmt::Debug for SerializationSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("SerializationSetup").field("factory_names", &self.factories.keys()).finish_non_exhaustive()
  }
}
