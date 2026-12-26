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

//! Which actor classes a peer may deploy here.

use alloc::{collections::BTreeSet, string::String};

use fraktor_remote_kernel_domain::remote_deployment::DeploymentAdmission;

/// The allow list of remote deployment (`RemoteDaemon.scala:285-315`).
///
/// It is disabled by default, as `pekko.remote.deployment.enable-allow-list` is off. It has the
/// canonical names of classes, as [`ActorFactoryRegistry`](super::ActorFactoryRegistry) knows them, and
/// compares them exactly. A name without a factory does no harm.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RemoteDeploymentAllowList {
  allowed_class_names: Option<BTreeSet<String>>,
}

impl RemoteDeploymentAllowList {
  /// The list that refuses no class.
  #[must_use]
  pub const fn disabled() -> Self {
    Self { allowed_class_names: None }
  }

  /// The list that refuses every class but `allowed_class_names`
  /// (`pekko.remote.deployment.allowed-actor-classes`).
  #[must_use]
  pub fn enabled(allowed_class_names: impl IntoIterator<Item = impl Into<String>>) -> Self {
    Self { allowed_class_names: Some(allowed_class_names.into_iter().map(Into::into).collect()) }
  }

  /// Whether the list refuses anything.
  #[must_use]
  pub const fn is_enabled(&self) -> bool {
    self.allowed_class_names.is_some()
  }

  /// True when the list is disabled or has the class of this canonical name.
  #[must_use]
  pub fn is_allowed(&self, canonical_name: &str) -> bool {
    self.admission(Some(canonical_name)) == DeploymentAdmission::Admitted
  }

  /// The names on the list, none when it is disabled.
  #[must_use]
  pub fn allowed_class_names(&self) -> BTreeSet<String> {
    self.allowed_class_names.clone().unwrap_or_default()
  }

  /// Judges a class by its canonical name, which only a registered class has.
  pub(super) fn admission(&self, canonical_name: Option<&str>) -> DeploymentAdmission {
    let names = self.allowed_class_names.as_ref();
    let is_listed = names.zip(canonical_name).is_some_and(|(names, name)| names.contains(name));
    DeploymentAdmission::decide(canonical_name.is_some(), self.is_enabled(), is_listed)
  }
}
