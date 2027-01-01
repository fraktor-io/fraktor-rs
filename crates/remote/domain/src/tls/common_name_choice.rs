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
  /// Looks at all attributes of one relative distinguished name: the place of each type, and the UTF-16 code units that
  /// its value sorts by.
  ///
  /// `Rdn.getType` tells only the type that sorts first, so a common name next to a type that sorts before it does
  /// not count. `Rdn.getValue` tells the value that sorts first among those of that type, and the first one of equal
  /// values.
  #[must_use]
  pub fn of<K: AsRef<[u16]>>(attributes: &[(AttributePlace, K)]) -> Self {
    let mut choice = Self::Missing;
    let mut index = attributes.len();
    while index > 0 {
      index -= 1;
      match attributes[index].0 {
        | AttributePlace::BeforeCommonName => return Self::Missing,
        | AttributePlace::CommonName => {
          let stays = match choice {
            | Self::At(best) => Self::sorts_before(attributes[best].1.as_ref(), attributes[index].1.as_ref()),
            | Self::Missing => false,
          };
          if !stays {
            choice = Self::At(index);
          }
        },
        | AttributePlace::AfterCommonName => {},
      }
    }
    choice
  }

  /// Whether `left` comes before `right` by the first code unit that differs, or else by being shorter.
  const fn sorts_before(left: &[u16], right: &[u16]) -> bool {
    let mut index = 0;
    while index < right.len() {
      if index >= left.len() {
        return true;
      }
      if left[index] != right[index] {
        return left[index] < right[index];
      }
      index += 1;
    }
    false
  }
}
