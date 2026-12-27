// SPDX-License-Identifier: Apache-2.0
//! Values of a trace as Rust values.

use anyhow::{anyhow, Result};
use fraktor_testkit_itf::replay::StepView;
use serde::{
  de::{DeserializeOwned, Error},
  Deserialize, Deserializer,
};

/// A whole number of a model. Inside a tagged value serde hands it over as text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Int(pub i64);

impl<'de> Deserialize<'de> for Int {
  fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Integer {
      Number(i64),
      Text(String),
    }
    match Integer::deserialize(from)? {
      | Integer::Number(number) => Ok(Self(number)),
      | Integer::Text(text) => text.parse().map(Self).map_err(D::Error::custom),
    }
  }
}

/// Names one of the two values of a model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub enum Side {
  Left,
  Right,
}

/// An argument of the call that a step makes.
pub fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| anyhow!("no argument `{name}`"))?;
  Ok(T::deserialize(value.clone())?)
}
