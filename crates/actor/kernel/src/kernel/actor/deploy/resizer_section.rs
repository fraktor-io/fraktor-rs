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

//! The resizer part of a deployment section.

use fraktor_actor_kernel_domain::actor::DeploySetting;

use super::typed_setting::TypedSetting;

const LOWER_BOUND: u32 = 1;
const UPPER_BOUND: u32 = 10;
const PRESSURE_THRESHOLD: i32 = 1;
const RAMPUP_RATE: f64 = 0.2;
const BACKOFF_THRESHOLD: f64 = 0.3;
const BACKOFF_RATE: f64 = 0.1;
const MESSAGES_PER_RESIZE: u32 = 10;

/// The `resizer` object of a section, key by key.
///
/// Each key is a [`DeploySetting`]: given with the value the configuration
/// holds, or unset. [`default`](Self::default) holds reference.conf's
/// `pekko.actor.deployment.default.resizer`; [`empty`](Self::empty) holds no
/// key. A section that holds this object at all enables the resizer, even
/// with `enabled = off` written out, as `Deployer.createRouterConfig` does
/// for backwards compatibility (`Deployer.scala:288-291`).
#[derive(Clone, PartialEq, Debug)]
pub struct ResizerSection {
  /// The `enabled`; the default is off.
  pub enabled: DeploySetting<bool>,
  /// The `lower-bound`; the default is one.
  pub lower_bound: DeploySetting<u32>,
  /// The `upper-bound`; the default is ten.
  pub upper_bound: DeploySetting<u32>,
  /// The `pressure-threshold`; the default is one. Signed, as in the
  /// original: its pressure test treats every value below one (zero
  /// and the negatives alike) by the same branch, so the value is
  /// held as written.
  pub pressure_threshold: DeploySetting<i32>,
  /// The `rampup-rate`; the default is 0.2.
  pub rampup_rate: DeploySetting<f64>,
  /// The `backoff-threshold`; the default is 0.3.
  pub backoff_threshold: DeploySetting<f64>,
  /// The `backoff-rate`; the default is 0.1.
  pub backoff_rate: DeploySetting<f64>,
  /// The `messages-per-resize`; the default is ten.
  pub messages_per_resize: DeploySetting<u32>,
}

impl Default for ResizerSection {
  /// The values of reference.conf's `pekko.actor.deployment.default.resizer`.
  fn default() -> Self {
    Self {
      enabled: DeploySetting::Given(false),
      lower_bound: DeploySetting::Given(LOWER_BOUND),
      upper_bound: DeploySetting::Given(UPPER_BOUND),
      pressure_threshold: DeploySetting::Given(PRESSURE_THRESHOLD),
      rampup_rate: DeploySetting::Given(RAMPUP_RATE),
      backoff_threshold: DeploySetting::Given(BACKOFF_THRESHOLD),
      backoff_rate: DeploySetting::Given(BACKOFF_RATE),
      messages_per_resize: DeploySetting::Given(MESSAGES_PER_RESIZE),
    }
  }
}

impl ResizerSection {
  /// The object of a configuration that holds no key of it.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      enabled: DeploySetting::NotGiven,
      lower_bound: DeploySetting::NotGiven,
      upper_bound: DeploySetting::NotGiven,
      pressure_threshold: DeploySetting::NotGiven,
      rampup_rate: DeploySetting::NotGiven,
      backoff_threshold: DeploySetting::NotGiven,
      backoff_rate: DeploySetting::NotGiven,
      messages_per_resize: DeploySetting::NotGiven,
    }
  }

  /// Returns this object with the keys it does not give taken from
  /// `other`, each by [`DeploySetting::with_fallback`], as `Config.withFallback`
  /// merges two objects (`Deployer.scala:112`).
  #[must_use]
  pub fn with_fallback(self, other: ResizerSection) -> Self {
    Self {
      enabled: self.enabled.with_fallback(other.enabled),
      lower_bound: self.lower_bound.with_fallback(other.lower_bound),
      upper_bound: self.upper_bound.with_fallback(other.upper_bound),
      pressure_threshold: self.pressure_threshold.with_fallback(other.pressure_threshold),
      rampup_rate: self.rampup_rate.with_fallback(other.rampup_rate),
      backoff_threshold: self.backoff_threshold.with_fallback(other.backoff_threshold),
      backoff_rate: self.backoff_rate.with_fallback(other.backoff_rate),
      messages_per_resize: self.messages_per_resize.with_fallback(other.messages_per_resize),
    }
  }

  /// Unsets each key that is given and that `keep` refuses.
  pub(super) fn retain_fields(&mut self, keep: &mut dyn FnMut(&str, &dyn TypedSetting) -> bool) {
    retain(&mut self.enabled, "enabled", keep);
    retain(&mut self.lower_bound, "lower-bound", keep);
    retain(&mut self.upper_bound, "upper-bound", keep);
    retain(&mut self.pressure_threshold, "pressure-threshold", keep);
    retain(&mut self.rampup_rate, "rampup-rate", keep);
    retain(&mut self.backoff_threshold, "backoff-threshold", keep);
    retain(&mut self.backoff_rate, "backoff-rate", keep);
    retain(&mut self.messages_per_resize, "messages-per-resize", keep);
  }

  /// The `enabled` the object reads, off when unset.
  pub(crate) fn read_enabled(&self) -> bool {
    *self.enabled.given_or(&false)
  }

  /// The `lower-bound` the object reads, reference.conf's default when unset.
  pub(crate) fn read_lower_bound(&self) -> u32 {
    *self.lower_bound.given_or(&LOWER_BOUND)
  }

  /// The `upper-bound` the object reads, reference.conf's default when unset.
  pub(crate) fn read_upper_bound(&self) -> u32 {
    *self.upper_bound.given_or(&UPPER_BOUND)
  }

  /// The `pressure-threshold` the object reads, reference.conf's default when unset.
  pub(crate) fn read_pressure_threshold(&self) -> i32 {
    *self.pressure_threshold.given_or(&PRESSURE_THRESHOLD)
  }

  /// The `rampup-rate` the object reads, reference.conf's default when unset.
  pub(crate) fn read_rampup_rate(&self) -> f64 {
    *self.rampup_rate.given_or(&RAMPUP_RATE)
  }

  /// The `backoff-threshold` the object reads, reference.conf's default when unset.
  pub(crate) fn read_backoff_threshold(&self) -> f64 {
    *self.backoff_threshold.given_or(&BACKOFF_THRESHOLD)
  }

  /// The `backoff-rate` the object reads, reference.conf's default when unset.
  pub(crate) fn read_backoff_rate(&self) -> f64 {
    *self.backoff_rate.given_or(&BACKOFF_RATE)
  }

  /// The `messages-per-resize` the object reads, reference.conf's default when unset.
  pub(crate) fn read_messages_per_resize(&self) -> u32 {
    *self.messages_per_resize.given_or(&MESSAGES_PER_RESIZE)
  }
}

fn retain<T: TypedSetting>(
  setting: &mut DeploySetting<T>,
  key: &str,
  keep: &mut dyn FnMut(&str, &dyn TypedSetting) -> bool,
) {
  if setting.given().is_some_and(|value| !keep(key, value)) {
    *setting = DeploySetting::NotGiven;
  }
}
