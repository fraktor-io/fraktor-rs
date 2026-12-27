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

//! The value of a typed field as the setting that a configuration holds.

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;

use super::{
  deployment_value::DeploymentValue, number_of_instances::NumberOfInstances, router_selection::RouterSelection,
};

/// A type that a field of a section or of one of its objects holds.
///
/// `Config.withFallback` keeps both values of a key when a substitution decides how they are merged. The
/// typed side of such a pair takes the form that it has on the wire.
pub(super) trait TypedSetting {
  fn setting(&self) -> DeploymentValue;
}

/// An object, whose keys are fields of their own.
impl TypedSetting for () {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::Object(BTreeMap::new())
  }
}

impl TypedSetting for bool {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::Boolean(*self)
  }
}

impl TypedSetting for i32 {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::Number(self.to_string())
  }
}

impl TypedSetting for u32 {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::Number(self.to_string())
  }
}

impl TypedSetting for f64 {
  /// JSON has no number for a value that is not finite, so it is its name.
  fn setting(&self) -> DeploymentValue {
    if self.is_finite() {
      DeploymentValue::Number(format!("{self:?}"))
    } else if self.is_nan() {
      DeploymentValue::from("NaN")
    } else {
      DeploymentValue::from(if self.is_sign_negative() { "-Infinity" } else { "Infinity" })
    }
  }
}

impl TypedSetting for Duration {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::Text(format!("{}ns", self.as_nanos()))
  }
}

impl TypedSetting for String {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::Text(self.clone())
  }
}

impl TypedSetting for Vec<String> {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::List(self.iter().map(TypedSetting::setting).collect())
  }
}

impl TypedSetting for NumberOfInstances {
  fn setting(&self) -> DeploymentValue {
    match self {
      | Self::Value(value) => value.setting(),
      | Self::NotANumber(text) => text.setting(),
    }
  }
}

impl TypedSetting for RouterSelection {
  fn setting(&self) -> DeploymentValue {
    DeploymentValue::from(match self {
      | Self::FromCode => "from-code",
      | other => other.fqcn(),
    })
  }
}
