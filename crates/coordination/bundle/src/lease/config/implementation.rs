// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A lease implementation that a program registers under a name.

use alloc::boxed::Box;
use core::{any::type_name, fmt};

use fraktor_actor_kernel::kernel::{actor::actor_system::WeakActorSystem, sync::Arc};

use crate::lease::{Lease, LeaseError, LeaseSettings};

type Create = dyn Fn(LeaseSettings, &WeakActorSystem) -> Result<Arc<dyn Lease>, LeaseError> + Send + Sync;

/// Stands for a class with a constructor for [`LeaseSettings`] and an actor system
/// (`LeaseProvider.scala:104-117`).
#[derive(Clone)]
pub(crate) struct Implementation {
  create: Arc<Create>,
  type_name: &'static str,
}

impl Implementation {
  pub(super) fn new<F>(create: F) -> Self
  where
    F: Fn(LeaseSettings, &WeakActorSystem) -> Result<Arc<dyn Lease>, LeaseError> + Send + Sync + 'static,
  {
    let create: Box<Create> = Box::new(create);
    Self { create: Arc::from(create), type_name: type_name::<F>() }
  }

  pub(crate) fn create(&self, settings: LeaseSettings, system: &WeakActorSystem) -> Result<Arc<dyn Lease>, LeaseError> {
    (self.create)(settings, system)
  }
}

impl fmt::Debug for Implementation {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.type_name)
  }
}
