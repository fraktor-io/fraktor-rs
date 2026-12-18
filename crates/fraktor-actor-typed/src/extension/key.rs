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

//! Registry key identifying a typed extension registration.

use core::any::{Any, TypeId};

/// Unique key identifying a typed [`ExtensionId`](crate::extension::ExtensionId).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExtensionKey {
  type_id: TypeId,
  discriminator: u64,
}

impl ExtensionKey {
  /// Returns the singleton key for extension id type `E`.
  #[must_use]
  pub fn of_type<E: Any + 'static>() -> Self {
    Self { type_id: TypeId::of::<E>(), discriminator: 0 }
  }

  /// Returns an instance-scoped key for extension id type `E`.
  #[must_use]
  pub fn with_discriminator<E: Any + 'static>(discriminator: u64) -> Self {
    Self { type_id: TypeId::of::<E>(), discriminator }
  }
}
