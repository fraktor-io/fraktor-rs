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

//! A value of a deployment section that no field of the section holds.

use alloc::{collections::BTreeMap, string::String, vec, vec::Vec};
use core::time::Duration;

use fraktor_actor_domain::actor::{
  number_setting::{NumberEquality, NumberSpelling, NumberValue},
  MergeShape,
};

use super::deployment_value_error::DeploymentValueError;

/// The value of a key in [`DeploymentSection::settings`](super::DeploymentSection::settings), with the type
/// that it has in the configuration.
///
/// Mirrors what `Config.getValue` answers for a key of `Deploy.config` (`Deployer.scala:70`). Two of them are equal
/// as two `ConfigValue`s are: numbers by their value, so `1.50` equals `1.5`, and the number `2` does not equal the
/// text `2`.
#[derive(Clone, Debug)]
pub enum DeploymentValue {
  /// `null`, which hides the value of a fallback.
  Null,
  /// `true` or `false`.
  Boolean(bool),
  /// A number as written, so that [`as_text`](Self::as_text) gives `1.50` for `1.50`.
  Number(String),
  /// A text, also when it reads as a number.
  Text(String),
  /// A list, whose items may have different types.
  List(Vec<DeploymentValue>),
  /// An object in a list, or one without keys. The keys of any other object have their own paths in the
  /// section.
  Object(BTreeMap<String, DeploymentValue>),
  /// A value that is not resolved, as HOCON: a substitution such as `${b}`, or a concatenation with one such as
  /// `${?a}[1]`.
  Substitution(String),
  /// The values of one key, the lowest first, when a substitution among them decides how they are merged. An
  /// object over `${b}` merges with it only if that is an object too.
  DelayedMerge(Vec<DeploymentValue>),
}

impl DeploymentValue {
  /// The names of `Config.getDuration`, in nanoseconds.
  const UNITS: [(&'static [&'static str], u128); 7] = [
    (&["ns", "nano", "nanos", "nanosecond", "nanoseconds"], 1),
    (&["us", "micro", "micros", "microsecond", "microseconds"], 1_000),
    (&["", "ms", "milli", "millis", "millisecond", "milliseconds"], 1_000_000),
    (&["s", "second", "seconds"], 1_000_000_000),
    (&["m", "minute", "minutes"], 60_000_000_000),
    (&["h", "hour", "hours"], 3_600_000_000_000),
    (&["d", "day", "days"], 86_400_000_000_000),
  ];

  /// The value as a text, as `Config.getString` gives it: numbers and booleans too, but no `null`, list, or
  /// object.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotResolved`] when the value waits for a substitution.
  pub fn as_text(&self) -> Result<Option<&str>, DeploymentValueError> {
    match self {
      | Self::Boolean(true) => Ok(Some("true")),
      | Self::Boolean(false) => Ok(Some("false")),
      | Self::Number(text) | Self::Text(text) => Ok(Some(text)),
      | Self::Null | Self::List(_) | Self::Object(_) => Ok(None),
      | Self::Substitution(_) | Self::DelayedMerge(_) => Err(DeploymentValueError::NotResolved),
    }
  }

  /// The number as `Config.getInt` gives it: without its fraction, when the rest fits in 32 bits.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotResolved`] when the value waits for a substitution.
  pub fn as_int(&self) -> Result<Option<i32>, DeploymentValueError> {
    let whole = self.as_text()?.map(str::trim).and_then(|text| {
      text.parse::<i64>().ok().or_else(|| {
        let number = text.parse::<f64>().ok().filter(|number| number.is_finite())?;
        Some(number as i64)
      })
    });
    Ok(whole.and_then(|whole| i32::try_from(whole).ok()))
  }

  /// The number as `Config.getDouble` gives it.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotResolved`] when the value waits for a substitution.
  pub fn as_double(&self) -> Result<Option<f64>, DeploymentValueError> {
    Ok(self.as_text()?.and_then(|text| text.trim().parse().ok()))
  }

  /// The flag as `Config.getBoolean` gives it, which takes the names in lower case only.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotResolved`] when the value waits for a substitution.
  pub fn as_boolean(&self) -> Result<Option<bool>, DeploymentValueError> {
    Ok(match self.as_text()?.map(str::trim) {
      | Some("true" | "yes" | "on") => Some(true),
      | Some("false" | "no" | "off") => Some(false),
      | _ => None,
    })
  }

  /// The duration as `Config.getDuration` gives it: a number and the letters at its end, which name the unit.
  /// The letter of an exponent is none of them.
  ///
  /// # Errors
  ///
  /// Returns [`DeploymentValueError::NotResolved`] when the value waits for a substitution.
  pub fn as_duration(&self) -> Result<Option<Duration>, DeploymentValueError> {
    Ok(self.as_text()?.and_then(Self::parse_duration))
  }

  fn parse_duration(text: &str) -> Option<Duration> {
    let text = text.trim();
    let number = text.trim_end_matches(char::is_alphabetic);
    let unit = &text[number.len()..];
    let (_, nanos) = Self::UNITS.iter().find(|(names, _)| names.contains(&unit))?;
    let number = number.trim();
    let total = match number.parse::<u128>() {
      | Ok(whole) => whole.checked_mul(*nanos)?,
      | Err(_) => {
        let fraction = number.parse::<f64>().ok().filter(|fraction| fraction.is_finite() && *fraction >= 0.0)?;
        (fraction * *nanos as f64) as u128
      },
    };
    let seconds = u64::try_from(total / 1_000_000_000).ok()?;
    Some(Duration::new(seconds, (total % 1_000_000_000) as u32))
  }

  /// This value over `fallback`, where at least one of them may wait for a substitution. A resolved value that is
  /// no object hides everything below it.
  pub(super) fn over(self, fallback: Self) -> Self {
    let lowest = match &self {
      | Self::DelayedMerge(layers) => layers.first().map(Self::merge_shape),
      | _ => None,
    };
    if self.merge_shape().hides_fallback(lowest) {
      return self;
    }
    let mut layers = fallback.into_layers();
    layers.extend(self.into_layers());
    Self::DelayedMerge(layers)
  }

  pub(super) const fn merge_shape(&self) -> MergeShape {
    match self {
      | Self::Null | Self::Boolean(_) | Self::Number(_) | Self::Text(_) | Self::List(_) => MergeShape::Scalar,
      | Self::Object(_) => MergeShape::Object,
      | Self::Substitution(_) => MergeShape::Substitution,
      | Self::DelayedMerge(_) => MergeShape::DelayedMerge,
    }
  }

  pub(super) const fn is_unresolved(&self) -> bool {
    matches!(self, Self::Substitution(_) | Self::DelayedMerge(_))
  }

  /// Whether this value, or one inside it, waits for a substitution.
  pub(super) fn holds_unresolved(&self) -> bool {
    match self {
      | Self::List(items) => items.iter().any(Self::holds_unresolved),
      | Self::Object(fields) => fields.values().any(Self::holds_unresolved),
      | value => value.is_unresolved(),
    }
  }

  /// The number that this scalar is. A configuration reads some spellings as a text, such as an integer beyond 64
  /// bits.
  fn number(&self) -> Option<NumberValue> {
    let Self::Number(spelling) = self else {
      return None;
    };
    match NumberSpelling::scan(spelling.as_bytes()) {
      | NumberSpelling::Integer => spelling.parse().ok().map(NumberValue::Integer),
      | NumberSpelling::Decimal => spelling.parse().ok().map(|double: f64| NumberValue::Double(double.to_bits())),
      | NumberSpelling::Text => None,
    }
  }

  fn into_layers(self) -> Vec<Self> {
    match self {
      | Self::DelayedMerge(layers) => layers,
      | value => vec![value],
    }
  }
}

impl PartialEq for DeploymentValue {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Number(left) | Self::Text(left), Self::Number(right) | Self::Text(right)) => {
        match NumberEquality::decide(self.number(), other.number()) {
          | NumberEquality::Equal => true,
          | NumberEquality::Different => false,
          | NumberEquality::ByText => left == right,
        }
      },
      | (Self::Null, Self::Null) => true,
      | (Self::Boolean(left), Self::Boolean(right)) => left == right,
      | (Self::List(left), Self::List(right)) | (Self::DelayedMerge(left), Self::DelayedMerge(right)) => left == right,
      | (Self::Object(left), Self::Object(right)) => left == right,
      | (Self::Substitution(left), Self::Substitution(right)) => left == right,
      | (
        Self::Null
        | Self::Boolean(_)
        | Self::Number(_)
        | Self::Text(_)
        | Self::List(_)
        | Self::Object(_)
        | Self::Substitution(_)
        | Self::DelayedMerge(_),
        _,
      ) => false,
    }
  }
}

impl From<String> for DeploymentValue {
  fn from(text: String) -> Self {
    Self::Text(text)
  }
}

impl From<&str> for DeploymentValue {
  fn from(text: &str) -> Self {
    Self::Text(String::from(text))
  }
}
