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

//! `CompressionProtocol.ClassManifestCompressionAdvertisementAck`
//! (`ArteryControlFormats.proto:54-57`).

use crate::kernel::control::UniqueAddress;

/// Acknowledgement of a class-manifest compression table advertisement (`manifest = "i"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassManifestCompressionAdvertisementAck {
  from: UniqueAddress,
  version: i8,
}

impl ClassManifestCompressionAdvertisementAck {
  /// Creates an acknowledgement for `version` from `from`.
  #[must_use]
  pub const fn new(from: UniqueAddress, version: i8) -> Self {
    Self { from, version }
  }

  /// The acknowledging system.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// The acknowledged table version byte.
  #[must_use]
  pub const fn version(&self) -> i8 {
    self.version
  }
}
