// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The version of the application that a member runs.

mod app_version_error;
mod version_parser;
mod version_parts;

use alloc::{borrow::ToOwned, string::String, sync::Arc};
use core::{
  cmp::Ordering,
  fmt,
  hash::{Hash, Hasher},
};

pub use app_version_error::AppVersionError;
use version_parts::VersionParts;

struct Parsed {
  text: String,
  parts: VersionParts,
}

/// The version of an application, such as `1.2.3`, `1.2-RC1` or `1.0.0+3-73475dce26`
/// (`Version.scala:29-203`).
///
/// One, two or three numbers are separated by dots, and a missing number counts as zero. A text may follow the
/// last of two or three numbers. When it starts with a number and a `-`, as in the format of `sbt-dynver`, that
/// number is the count of commits and compares as a number. A text without a dot that is not a number, such as
/// `2024-01-31` or `1-RC1`, is a version without numbers.
///
/// Two versions are equal when they mean the same, so `1.2` is `1.2.0`.
///
/// The type has no `Ord`. [`compare`](Self::compare) subtracts the numbers as 32-bit integers, as upstream does, and
/// that is a consistent order only while no number is negative. `-5.0` is a version.
#[derive(Clone)]
pub struct AppVersion(Arc<Parsed>);

impl AppVersion {
  /// Reads a version.
  ///
  /// # Errors
  ///
  /// Returns [`AppVersionError`] when the text is empty, has too many parts, or has a part that has to be a
  /// number and is none.
  pub fn parse(text: &str) -> Result<Self, AppVersionError> {
    let parts = version_parser::parse(text)?;
    Ok(Self(Arc::new(Parsed { text: text.to_owned(), parts })))
  }

  /// Compares two versions (`Version.scala:156-183`). The numbers decide first. A version without a text after its
  /// numbers is newer than the same version with one, and two texts compare by their UTF-16 code units.
  pub fn compare(&self, other: &Self) -> Ordering {
    self.0.parts.compare(&other.0.parts)
  }

  /// The text that the version was read from.
  pub fn as_str(&self) -> &str {
    &self.0.text
  }
}

impl Default for AppVersion {
  /// The version `0.0.0` (`Version.scala:20`).
  fn default() -> Self {
    Self(Arc::new(Parsed { text: "0.0.0".to_owned(), parts: VersionParts::default() }))
  }
}

impl PartialEq for AppVersion {
  fn eq(&self, other: &Self) -> bool {
    self.0.parts == other.0.parts
  }
}

impl Eq for AppVersion {}

impl Hash for AppVersion {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.0.parts.hash(state);
  }
}

impl fmt::Display for AppVersion {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0.text)
  }
}

impl fmt::Debug for AppVersion {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("AppVersion").field(&self.0.text).finish()
  }
}
