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

//! The provider a system starts with.

use alloc::boxed::Box;
use alloc::format;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref_provider::{ActorRefProvider, LocalActorRefProvider};
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::setup::BootstrapSetup;
use crate::kernel::actor::ProviderSelection;
use crate::kernel::executor::SharedTables;
use crate::kernel::sync::{Arc, Weak};

/// The selected provider of a system, and the local one it may build on.
pub(crate) struct SystemProvider {
  local: LocalActorRefProvider,
  selected: Arc<dyn ActorRefProvider>,
}

impl SystemProvider {
  /// The local provider alone.
  pub(crate) fn local(root_path: ActorPath) -> Self {
    let local = LocalActorRefProvider::new(root_path);
    let selected = Arc::from(Box::new(local.clone()) as Box<dyn ActorRefProvider>);
    Self { local, selected }
  }

  /// Makes the provider `bootstrap` selects (`ActorSystem.scala:998-1006`).
  ///
  /// Returns [`ConfigurationError`] when the selection has no factory or its
  /// factory fails. No other provider steps in then.
  pub(crate) fn select(root_path: ActorPath, bootstrap: Option<&BootstrapSetup>) -> Result<Self, ConfigurationError> {
    let selection = bootstrap.and_then(BootstrapSetup::actor_ref_provider).unwrap_or(&ProviderSelection::Local);
    match (bootstrap.and_then(BootstrapSetup::actor_ref_provider_factory), selection) {
      | (Some(factory), _) => {
        let local = LocalActorRefProvider::new(root_path);
        let selected = factory.create(local.clone())?;
        Ok(Self { local, selected })
      },
      | (None, ProviderSelection::Local) => Ok(Self::local(root_path)),
      | (None, missing) => Err(ConfigurationError::new(format!(
        "the actor reference provider {missing:?} [{}] has no factory; register one with \
         BootstrapSetup::with_actor_ref_provider_factory",
        missing.fqcn()
      ))),
    }
  }

  /// Returns the path of the root guardian of the system.
  pub(crate) fn root_path(&self) -> &ActorPath {
    self.local.root_path()
  }

  /// Makes the system known to the local provider and returns the selected one.
  pub(crate) fn init(self, system: Weak<SharedTables>) -> Arc<dyn ActorRefProvider> {
    self.local.init(system);
    self.selected
  }
}
