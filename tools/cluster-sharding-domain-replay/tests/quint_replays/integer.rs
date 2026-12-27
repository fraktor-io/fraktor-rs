// SPDX-License-Identifier: Apache-2.0
//! Integers inside tagged values.

use serde::{de::Error, Deserialize, Deserializer};

/// An integer that serde hands over as a number or as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Integer(pub i64);

impl<'de> Deserialize<'de> for Integer {
  fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Form {
      Number(i64),
      Text(String),
    }
    match Form::deserialize(from)? {
      | Form::Number(number) => Ok(Self(number)),
      | Form::Text(text) => text.parse().map(Self).map_err(D::Error::custom),
    }
  }
}
