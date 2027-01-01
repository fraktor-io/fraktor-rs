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

//! A recipe that another node can repeat.

use alloc::{collections::BTreeSet, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::{
  actor::{deploy::Deploy, error::ConfigurationError, Props},
  message::Message,
};

/// A [`Props`] with the class name and the constructor arguments it was made from: what
/// `Props.clazz` and `Props.args` are in Pekko, where every recipe has them. An
/// [`ActorFactoryRegistry`](super::ActorFactoryRegistry) makes it.
#[derive(Clone)]
pub struct RemoteProps {
  class_name: String,
  canonical_name: String,
  args: DropOneByOne<Vec<Message>>,
  props: Props,
}

impl RemoteProps {
  pub(super) const fn new(
    class_name: String,
    canonical_name: String,
    args: DropOneByOne<Vec<Message>>,
    props: Props,
  ) -> Self {
    Self { class_name, canonical_name, args, props }
  }

  /// The name under which the factory is registered.
  #[must_use]
  pub fn class_name(&self) -> &str {
    &self.class_name
  }

  /// The name under which the allow list knows the class.
  pub(crate) fn canonical_name(&self) -> &str {
    &self.canonical_name
  }

  /// The constructor arguments.
  #[must_use]
  pub fn args(&self) -> &[Message] {
    &self.args
  }

  /// The recipe itself.
  #[must_use]
  pub const fn props(&self) -> &Props {
    &self.props
  }

  /// Layers `deploy` over the deployment of the recipe, as [`Props::with_deploy`] does.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when `deploy` names a consistent-hashing router that does not
  /// layer over the router of the recipe.
  pub fn with_deploy(mut self, deploy: &Deploy) -> Result<Self, ConfigurationError> {
    self.props = self.props.with_deploy(deploy)?;
    Ok(self)
  }

  /// Replaces the deployment of the recipe, as [`Props::with_replaced_deploy`] does.
  #[must_use]
  pub(super) fn with_replaced_deploy(mut self, deploy: &Deploy) -> Self {
    self.props = self.props.with_replaced_deploy(deploy);
    self
  }

  /// Replaces the tags of the recipe, as [`Props::with_tags`] does.
  #[must_use]
  pub fn with_tags(mut self, tags: BTreeSet<String>) -> Self {
    self.props = self.props.with_tags(tags);
    self
  }
}
