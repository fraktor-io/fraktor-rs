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

//! What a deployment section holds at the path of a key.

use super::SettingReading;

/// The form of the value at a path, or why there is none.
///
/// A value that is written hides the one of `reference.conf` at its path and beneath it, whatever its type is
/// (`Deployer.scala:271`). So only [`Missing`](Self::Missing) reads as the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingForm {
  /// Nothing is written at the path, and only objects are above it.
  Missing,
  /// A key above the path holds a value that is no object.
  BelowValue,
  /// `null`.
  Null,
  /// A text, a number, or a flag.
  Scalar,
  /// A list.
  List,
  /// An object that has a number among its keys.
  IndexedObject,
  /// An object without one, also one without any key.
  Object,
  /// A value that waits for a substitution.
  Unresolved,
}

impl SettingForm {
  /// How `getString` reads the key (`RemoteDeployer.scala:41`).
  #[must_use]
  pub const fn read_as_text(self) -> SettingReading {
    match self {
      | Self::Missing => SettingReading::Default,
      | Self::Scalar => SettingReading::Written,
      | Self::BelowValue | Self::Null | Self::List | Self::IndexedObject | Self::Object | Self::Unresolved => {
        SettingReading::Refused
      },
    }
  }

  /// How `getStringList` reads the key, before it reads the items (`RemoteDeployer.scala:45`). An object with
  /// numbers as keys is a list for it.
  #[must_use]
  pub const fn read_as_list(self) -> SettingReading {
    match self {
      | Self::Missing => SettingReading::Default,
      | Self::List | Self::IndexedObject => SettingReading::Written,
      | Self::BelowValue | Self::Null | Self::Scalar | Self::Object | Self::Unresolved => SettingReading::Refused,
    }
  }
}
