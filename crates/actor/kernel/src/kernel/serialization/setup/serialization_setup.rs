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

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec::Vec};
use core::fmt;

use crate::kernel::{
  actor::setup::{ActorSystemSetup, Setup},
  sync::Arc,
};

use super::{super::Serializer, SerializerDetails, SerializerFactoryContext};

type DetailsFactory = dyn Fn(&mut SerializerFactoryContext<'_>) -> Vec<SerializerDetails> + Send + Sync;
type NamedFactory = dyn Fn(&mut SerializerFactoryContext<'_>) -> Arc<dyn Serializer> + Send + Sync;

/// Supplies serializer instances and named factories when the actor system starts.
#[derive(Clone)]
pub struct SerializationSetup {
  pub(in super::super) create: Arc<DetailsFactory>,
  pub(in super::super) factories: BTreeMap<String, Arc<NamedFactory>>,
}

impl SerializationSetup {
  /// Supplies a function that declares types and returns serializers and their bindings.
  pub fn new(
    create: impl Fn(&mut SerializerFactoryContext<'_>) -> Vec<SerializerDetails> + Send + Sync + 'static,
  ) -> Self {
    Self { create: Arc::from(Box::new(create) as Box<DetailsFactory>), factories: BTreeMap::new() }
  }

  /// Registers a factory under the name used by a serializer setting.
  pub fn with_named_factory(
    mut self,
    name: &str,
    create: impl Fn(&mut SerializerFactoryContext<'_>) -> Arc<dyn Serializer> + Send + Sync + 'static,
  ) -> Self {
    self.factories.insert(String::from(name), Arc::from(Box::new(create) as Box<NamedFactory>));
    self
  }

  /// Combines `self` with `later`, running `self`'s factory before `later`'s
  /// and letting `later`'s named factories override `self`'s on key collisions.
  ///
  /// A type that both bind keeps the serializer of `self`, as one that the settings bind keeps theirs. Subtypes
  /// without a binding of their own take the one of `later` (`Serialization.scala:514-529`).
  #[must_use]
  pub fn then(self, later: Self) -> Self {
    let first = self.create;
    let second = later.create;
    let mut factories = self.factories;
    factories.extend(later.factories);
    let create = Arc::from(Box::new(move |cx: &mut SerializerFactoryContext<'_>| {
      let mut details = first(cx);
      details.extend(second(cx));
      details
    }) as Box<DetailsFactory>);
    Self { create, factories }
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
