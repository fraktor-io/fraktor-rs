// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Startup configuration of eager typed extensions and library extensions.

use alloc::{format, sync::Arc, vec::Vec};
use core::{convert::Infallible, fmt};

use fraktor_actor_kernel::kernel::{
  actor::{extension::ExtensionError, setup::Setup},
  drop_one_by_one::DropOneByOne,
};

use crate::{actor_system::ActorSystem, extension::ExtensionId, logging::LogLevel};

type StartupLoader = Arc<dyn Fn(&ActorSystem<Infallible>) -> Result<(), ExtensionError> + Send + Sync>;

/// Startup lists for `pekko.actor.typed.library-extensions` and `pekko.actor.typed.extensions`.
#[derive(Clone, Default)]
pub struct TypedExtensionsSetup {
  library_extensions: DropOneByOne<Vec<StartupLoader>>,
  extensions: DropOneByOne<Vec<StartupLoader>>,
}

impl TypedExtensionsSetup {
  /// Creates an empty typed extensions startup configuration.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Adds `id` to `pekko.actor.typed.library-extensions`.
  #[must_use]
  pub fn with_library_extension<E: ExtensionId>(self, id: E) -> Self {
    self.with_library_extension_result(Ok(id))
  }

  /// Adds a fallibly resolved library extension (`throwOnLoadFail = true`).
  #[must_use]
  pub fn with_library_extension_result<E: ExtensionId>(mut self, id: Result<E, ExtensionError>) -> Self {
    self.library_extensions.push(Arc::new(move |system| match &id {
      | Ok(ext_id) => system.register_extension(ext_id).map(|_| ()),
      | Err(error) => Err(error.clone()),
    }));
    self
  }

  /// Adds `id` to `pekko.actor.typed.extensions`.
  #[must_use]
  pub fn with_extension<E: ExtensionId>(self, id: E) -> Self {
    self.with_extension_result(Ok(id))
  }

  /// Adds a fallibly resolved extension (`throwOnLoadFail = false` on resolve).
  #[must_use]
  pub fn with_extension_result<E: ExtensionId>(mut self, id: Result<E, ExtensionError>) -> Self {
    self.extensions.push(Arc::new(move |system| match &id {
      | Ok(ext_id) => system.register_extension(ext_id).map(|_| ()),
      | Err(error) => {
        system.log().log(LogLevel::Error, &format!("While trying to load extension, skipping: {error}"), None, None);
        Ok(())
      },
    }));
    self
  }

  pub(crate) fn load_into(&self, system: &ActorSystem<Infallible>) -> Result<(), ExtensionError> {
    self.library_extensions.iter().chain(self.extensions.iter()).try_for_each(|loader| loader(system))
  }
}

impl fmt::Debug for TypedExtensionsSetup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("TypedExtensionsSetup").field(&(self.library_extensions.len(), self.extensions.len())).finish()
  }
}

impl Setup for TypedExtensionsSetup {}
