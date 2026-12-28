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

//! Whether a merge that waits for a substitution keeps a setting as it was written.

#[cfg(test)]
#[path = "setting_retention_test.rs"]
mod tests;

use super::MergeShape;

/// Which value of a field enters a merge that waits for a substitution.
///
/// `Config.withFallback` (`Deployer.scala:112`) keeps both values of such a merge as they were written. A
/// configuration of Pekko cannot change after it was read, but a field here can be set to something else, and
/// then the setting that it was read from is out of date.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum SettingRetention {
  /// The setting stays as it was written.
  Kept,
  /// The value of the field takes the place of the setting.
  Replaced,
}

impl SettingRetention {
  /// Decides whether the setting at the path of a given field stays.
  ///
  /// `written` is the setting there, `None` when there is none. `reads_as_field` says whether reading it
  /// gives the value that the field holds. A setting that waits for a substitution cannot be read yet, so it
  /// stays whatever `reads_as_field` says.
  #[must_use]
  pub const fn decide(written: Option<MergeShape>, reads_as_field: bool) -> Self {
    match written {
      | None => Self::Replaced,
      | Some(MergeShape::Substitution | MergeShape::DelayedMerge) => Self::Kept,
      | Some(MergeShape::Scalar | MergeShape::Object) => {
        if reads_as_field {
          Self::Kept
        } else {
          Self::Replaced
        }
      },
    }
  }
}
