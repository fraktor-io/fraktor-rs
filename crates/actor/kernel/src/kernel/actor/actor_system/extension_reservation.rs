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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use crate::kernel::actor::actor_system::ExtensionRegistry;
use crate::kernel::actor::extension::ExtensionKey;
use crate::kernel::actor::extension::{ExtensionEntry, ExtensionError};

/// Records a failed factory if control unwinds before it publishes a result.
pub(super) struct ExtensionReservation<'a> {
  registry: &'a dyn ExtensionRegistry,
  key: Option<&'a ExtensionKey>,
}

impl<'a> ExtensionReservation<'a> {
  pub(super) const fn new(registry: &'a dyn ExtensionRegistry, key: &'a ExtensionKey) -> Self {
    Self { registry, key: Some(key) }
  }

  pub(super) fn finish(&mut self) {
    self.key = None;
  }
}

impl Drop for ExtensionReservation<'_> {
  fn drop(&mut self) {
    if let Some(key) = self.key {
      drop(self.registry.publish(key, &ExtensionEntry::Failed(ExtensionError::creation_panicked())));
    }
  }
}
