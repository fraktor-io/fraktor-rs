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

//! The `optimal-size-exploring-resizer` section of a deployment configuration.

use core::time::Duration;

use fraktor_actor_kernel_domain::actor::DeploySetting;

use super::typed_setting::TypedSetting;

const LOWER_BOUND: u32 = 1;
const UPPER_BOUND: u32 = 10;
const CHANCE_OF_RAMPING_DOWN_WHEN_FULL: f64 = 0.2;
const ACTION_INTERVAL: Duration = Duration::from_secs(5);
const DOWNSIZE_AFTER_UNDERUTILIZED_FOR: Duration = Duration::from_secs(72 * 3600);
const OPTIMIZATION_RANGE: u32 = 16;
const EXPLORE_STEP_SIZE: f64 = 0.1;
const CHANCE_OF_EXPLORATION: f64 = 0.4;
const DOWNSIZE_RATIO: f64 = 0.8;
const WEIGHT_OF_LATEST_METRIC: f64 = 0.5;

/// The `optimal-size-exploring-resizer` object of a
/// [`DeploymentSection`](super::DeploymentSection), key by key.
///
/// Each key is a [`DeploySetting`]: given with the value the configuration
/// holds, or unset. [`default`](Self::default) holds reference.conf's
/// `pekko.actor.deployment.default.optimal-size-exploring-resizer`;
/// [`empty`](Self::empty) holds no key. The resizer is enabled only when
/// `enabled` reads on (`Resizer.fromConfig`, `Resizer.scala:80-90`).
#[derive(Clone, PartialEq, Debug)]
pub struct OptimalSizeExploringResizerSection {
  /// The `enabled`; the default is off.
  pub enabled: DeploySetting<bool>,
  /// The `lower-bound`; default is 1.
  pub lower_bound: DeploySetting<u32>,
  /// The `upper-bound`; default is 10 in `reference.conf`.
  pub upper_bound: DeploySetting<u32>,
  /// The `chance-of-ramping-down-when-full`; default is 0.2.
  pub chance_of_ramping_down_when_full: DeploySetting<f64>,
  /// The `action-interval`; default is 5 seconds.
  pub action_interval: DeploySetting<Duration>,
  /// The `downsize-after-underutilized-for`; default is 72 hours.
  pub downsize_after_underutilized_for: DeploySetting<Duration>,
  /// The `optimization-range`; default is 16.
  pub optimization_range: DeploySetting<u32>,
  /// The `explore-step-size`; default is 0.1.
  pub explore_step_size: DeploySetting<f64>,
  /// The `chance-of-exploration`; default is 0.4.
  pub chance_of_exploration: DeploySetting<f64>,
  /// The `downsize-ratio`; default is 0.8.
  pub downsize_ratio: DeploySetting<f64>,
  /// The `weight-of-latest-metric`; default is 0.5.
  pub weight_of_latest_metric: DeploySetting<f64>,
}

impl Default for OptimalSizeExploringResizerSection {
  /// The values of `reference.conf`'s
  /// `pekko.actor.deployment.default.optimal-size-exploring-resizer`.
  fn default() -> Self {
    Self {
      enabled: DeploySetting::Given(false),
      lower_bound: DeploySetting::Given(LOWER_BOUND),
      upper_bound: DeploySetting::Given(UPPER_BOUND),
      chance_of_ramping_down_when_full: DeploySetting::Given(CHANCE_OF_RAMPING_DOWN_WHEN_FULL),
      action_interval: DeploySetting::Given(ACTION_INTERVAL),
      downsize_after_underutilized_for: DeploySetting::Given(DOWNSIZE_AFTER_UNDERUTILIZED_FOR),
      optimization_range: DeploySetting::Given(OPTIMIZATION_RANGE),
      explore_step_size: DeploySetting::Given(EXPLORE_STEP_SIZE),
      chance_of_exploration: DeploySetting::Given(CHANCE_OF_EXPLORATION),
      downsize_ratio: DeploySetting::Given(DOWNSIZE_RATIO),
      weight_of_latest_metric: DeploySetting::Given(WEIGHT_OF_LATEST_METRIC),
    }
  }
}

impl OptimalSizeExploringResizerSection {
  /// The object of a configuration that holds no key of it.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      enabled: DeploySetting::NotGiven,
      lower_bound: DeploySetting::NotGiven,
      upper_bound: DeploySetting::NotGiven,
      chance_of_ramping_down_when_full: DeploySetting::NotGiven,
      action_interval: DeploySetting::NotGiven,
      downsize_after_underutilized_for: DeploySetting::NotGiven,
      optimization_range: DeploySetting::NotGiven,
      explore_step_size: DeploySetting::NotGiven,
      chance_of_exploration: DeploySetting::NotGiven,
      downsize_ratio: DeploySetting::NotGiven,
      weight_of_latest_metric: DeploySetting::NotGiven,
    }
  }

  /// Returns this object with the keys it does not give taken from
  /// `other`, each by [`DeploySetting::with_fallback`], as `Config.withFallback`
  /// merges two objects (`Deployer.scala:112`).
  #[must_use]
  pub fn with_fallback(self, other: OptimalSizeExploringResizerSection) -> Self {
    Self {
      enabled: self.enabled.with_fallback(other.enabled),
      lower_bound: self.lower_bound.with_fallback(other.lower_bound),
      upper_bound: self.upper_bound.with_fallback(other.upper_bound),
      chance_of_ramping_down_when_full: self
        .chance_of_ramping_down_when_full
        .with_fallback(other.chance_of_ramping_down_when_full),
      action_interval: self.action_interval.with_fallback(other.action_interval),
      downsize_after_underutilized_for: self
        .downsize_after_underutilized_for
        .with_fallback(other.downsize_after_underutilized_for),
      optimization_range: self.optimization_range.with_fallback(other.optimization_range),
      explore_step_size: self.explore_step_size.with_fallback(other.explore_step_size),
      chance_of_exploration: self.chance_of_exploration.with_fallback(other.chance_of_exploration),
      downsize_ratio: self.downsize_ratio.with_fallback(other.downsize_ratio),
      weight_of_latest_metric: self.weight_of_latest_metric.with_fallback(other.weight_of_latest_metric),
    }
  }

  /// Unsets each key that is given and that `keep` refuses.
  pub(super) fn retain_fields(&mut self, keep: &mut dyn FnMut(&str, &dyn TypedSetting) -> bool) {
    retain(&mut self.enabled, "enabled", keep);
    retain(&mut self.lower_bound, "lower-bound", keep);
    retain(&mut self.upper_bound, "upper-bound", keep);
    retain(&mut self.chance_of_ramping_down_when_full, "chance-of-ramping-down-when-full", keep);
    retain(&mut self.action_interval, "action-interval", keep);
    retain(&mut self.downsize_after_underutilized_for, "downsize-after-underutilized-for", keep);
    retain(&mut self.optimization_range, "optimization-range", keep);
    retain(&mut self.explore_step_size, "explore-step-size", keep);
    retain(&mut self.chance_of_exploration, "chance-of-exploration", keep);
    retain(&mut self.downsize_ratio, "downsize-ratio", keep);
    retain(&mut self.weight_of_latest_metric, "weight-of-latest-metric", keep);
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

  /// The `chance-of-ramping-down-when-full` the object reads, reference.conf's default when unset.
  pub(crate) fn read_chance_of_ramping_down_when_full(&self) -> f64 {
    *self.chance_of_ramping_down_when_full.given_or(&CHANCE_OF_RAMPING_DOWN_WHEN_FULL)
  }

  /// The `action-interval` the object reads, reference.conf's default when unset.
  pub(crate) fn read_action_interval(&self) -> Duration {
    *self.action_interval.given_or(&ACTION_INTERVAL)
  }

  /// The `downsize-after-underutilized-for` the object reads, reference.conf's default when unset.
  pub(crate) fn read_downsize_after_underutilized_for(&self) -> Duration {
    *self.downsize_after_underutilized_for.given_or(&DOWNSIZE_AFTER_UNDERUTILIZED_FOR)
  }

  /// The `optimization-range` the object reads, reference.conf's default when unset.
  pub(crate) fn read_optimization_range(&self) -> u32 {
    *self.optimization_range.given_or(&OPTIMIZATION_RANGE)
  }

  /// The `explore-step-size` the object reads, reference.conf's default when unset.
  pub(crate) fn read_explore_step_size(&self) -> f64 {
    *self.explore_step_size.given_or(&EXPLORE_STEP_SIZE)
  }

  /// The `chance-of-exploration` the object reads, reference.conf's default when unset.
  pub(crate) fn read_chance_of_exploration(&self) -> f64 {
    *self.chance_of_exploration.given_or(&CHANCE_OF_EXPLORATION)
  }

  /// The `downsize-ratio` the object reads, reference.conf's default when unset.
  pub(crate) fn read_downsize_ratio(&self) -> f64 {
    *self.downsize_ratio.given_or(&DOWNSIZE_RATIO)
  }

  /// The `weight-of-latest-metric` the object reads, reference.conf's default when unset.
  pub(crate) fn read_weight_of_latest_metric(&self) -> f64 {
    *self.weight_of_latest_metric.given_or(&WEIGHT_OF_LATEST_METRIC)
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
