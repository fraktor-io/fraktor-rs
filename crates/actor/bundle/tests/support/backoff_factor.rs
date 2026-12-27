// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The numbers that stand for the `Factor` of `backoff_options_rules`.

use serde::Deserialize;

/// A number on each side of each bound that a check of a factor has.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Factor {
  NotANumber,
  MinusInfinity,
  JustBelowZero,
  MinusZero,
  Zero,
  JustAboveZero,
  JustBelowOne,
  One,
  JustAboveOne,
  Largest,
  PlusInfinity,
}

impl Factor {
  pub(crate) const fn value(self) -> f64 {
    match self {
      | Self::NotANumber => f64::NAN,
      | Self::MinusInfinity => f64::NEG_INFINITY,
      | Self::JustBelowZero => 0.0_f64.next_down(),
      | Self::MinusZero => -0.0,
      | Self::Zero => 0.0,
      | Self::JustAboveZero => 0.0_f64.next_up(),
      | Self::JustBelowOne => 1.0_f64.next_down(),
      | Self::One => 1.0,
      | Self::JustAboveOne => 1.0_f64.next_up(),
      | Self::Largest => f64::MAX,
      | Self::PlusInfinity => f64::INFINITY,
    }
  }
}
