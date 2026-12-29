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

//! Which attribute of a relative distinguished name is its common name (`X509Readers.scala:32-36`).

use super::AttributePlace;

/// What `collectFirst` finds in one relative distinguished name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommonNameChoice {
  /// The common name is the value of the attribute at this place.
  At(usize),
  /// The relative distinguished name is not a common name.
  Missing,
}

impl CommonNameChoice {
  /// Looks at the types of all attributes of one relative distinguished name.
  ///
  /// `Rdn.getType` tells only the type that sorts first, so a common name next to a type that sorts before it does
  /// not count.
  #[must_use]
  pub const fn of(places: &[AttributePlace]) -> Self {
    let mut choice = Self::Missing;
    let mut index = places.len();
    while index > 0 {
      index -= 1;
      match places[index] {
        | AttributePlace::BeforeCommonName => return Self::Missing,
        | AttributePlace::CommonName => choice = Self::At(index),
        | AttributePlace::AfterCommonName => {},
      }
    }
    choice
  }
}
