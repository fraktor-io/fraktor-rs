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

//! What decides whether two scalars of a configuration are equal.

use super::NumberValue;

#[cfg(test)]
#[path = "number_equality_test.rs"]
mod tests;

/// The verdict on two settings, each of which is a number or a text.
///
/// `Deploy.equals` compares two configurations (`Deployer.scala:146-156`), in which `1.50` equals `1.5` and the
/// number `2` does not equal the text `"2"`.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum NumberEquality {
  /// Both are the same number.
  Equal,
  /// They are different numbers, or only one of them is a number.
  Different,
  /// Both are texts, whose characters decide.
  ByText,
}

impl NumberEquality {
  /// Compares two settings, where `None` is one that is read as a text.
  #[must_use]
  pub const fn decide(left: Option<NumberValue>, right: Option<NumberValue>) -> Self {
    match (left, right) {
      | (None, None) => Self::ByText,
      | (Some(left), Some(right)) if left.is_same(right) => Self::Equal,
      | _ => Self::Different,
    }
  }
}
