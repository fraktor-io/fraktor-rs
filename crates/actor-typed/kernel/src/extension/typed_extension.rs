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

//! A typed extension as the registry of the classic system keeps it.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::extension::Extension as ClassicExtension;

use crate::extension::Extension;

/// Holds the instance that a typed system hands out.
pub(crate) struct TypedExtension<T>(Arc<T>);

impl<T> TypedExtension<T> {
  pub(crate) fn new(extension: T) -> Self {
    Self(Arc::new(extension))
  }

  pub(crate) fn instance(&self) -> Arc<T> {
    Arc::clone(&self.0)
  }
}

impl<T: Extension> ClassicExtension for TypedExtension<T> {}
