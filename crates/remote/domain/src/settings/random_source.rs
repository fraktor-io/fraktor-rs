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

//! Where the TLS engines get their random numbers (`SecureRandomFactory.scala:44-55`).

use super::SettingName;

/// The generator that `random-number-generator` asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RandomSource {
  /// The secure generator of the platform (`new SecureRandom`).
  PlatformDefault,
  /// The generator of that name (`SecureRandom.getInstance`), if the platform has it.
  Named,
}

impl RandomSource {
  /// The generator called `name`. An empty name and `SecureRandom` stand for the default one.
  #[must_use]
  pub const fn of(name: SettingName<'_>) -> Self {
    if name.is(b"") || name.is(b"SecureRandom") {
      Self::PlatformDefault
    } else {
      Self::Named
    }
  }
}
