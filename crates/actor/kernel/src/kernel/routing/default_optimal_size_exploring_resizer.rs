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

//! Metrics-based pool resizer that explores and optimizes for throughput.

use alloc::{collections::BTreeMap, format};
use core::{fmt, mem, time::Duration};

use fraktor_actor_kernel_domain::routing::{OptimalResizerAction, OptimalResizerPolicy};
use fraktor_actor_port::{sync::LockFactory, Clock};

use super::{OptimalSizeExploringResizer, ResizeRecord, Resizer, Routee, UnderUtilizationStreak};
use crate::kernel::{
  actor::{
    deploy::{DeployError, OptimalSizeExploringResizerSection},
    supervision::ActorError,
  },
  execution_host,
  sync::{Arc, LockCell, SpinLockFactory},
};

struct ExploringState {
  performance_log: BTreeMap<i32, Duration>,
  record: ResizeRecord,
  stop_exploring: bool,
}

impl ExploringState {
  fn new() -> Self {
    Self { performance_log: BTreeMap::new(), record: ResizeRecord::default(), stop_exploring: false }
  }
}

/// Resizes a pool toward the pool size that yields the highest message throughput.
///
/// Mirrors `org.apache.pekko.routing.DefaultOptimalSizeExploringResizer`
/// (`routing/OptimalSizeExploringResizer.scala:133-315`).
pub struct DefaultOptimalSizeExploringResizer {
  lower_bound: u32,
  upper_bound: u32,
  chance_of_scaling_down_when_full: f64,
  action_interval: Duration,
  num_of_adjacent_sizes_to_consider_during_optimization: u32,
  explore_step_size: f64,
  downsize_ratio: f64,
  downsize_after_underutilized_for: Duration,
  exploration_probability: f64,
  weight_of_latest_metric: f64,
  clock: Option<Arc<dyn Clock>>,
  state: Arc<LockCell<ExploringState>>,
}

impl DefaultOptimalSizeExploringResizer {
  /// Builds a resizer from a typed configuration section, applying Pekko's
  /// constructor validation.
  ///
  /// # Errors
  ///
  /// Returns [`DeployError::InvalidResizer`] when any parameter violates
  /// Pekko's `IllegalArgumentException` checks.
  pub fn from_section(section: &OptimalSizeExploringResizerSection) -> Result<Self, DeployError> {
    if section.read_upper_bound() < section.read_lower_bound() {
      return Err(DeployError::InvalidResizer {
        reason: format!(
          "upperBound must be >= lowerBound, was: [{}] < [{}]",
          section.read_upper_bound(),
          section.read_lower_bound()
        ),
      });
    }
    if i32::try_from(section.read_upper_bound()).is_err() {
      return Err(DeployError::InvalidResizer {
        reason: format!("upperBound must be <= {}, was [{}]", i32::MAX, section.read_upper_bound()),
      });
    }
    if section.read_optimization_range() < 2 {
      return Err(DeployError::InvalidResizer {
        reason: format!(
          "numOfAdjacentSizesToConsiderDuringOptimization must be >= 2, was: [{}]",
          section.read_optimization_range()
        ),
      });
    }
    check_param_as_probability(section.read_chance_of_ramping_down_when_full(), "chanceOfScalingDownWhenFull")?;
    check_param_as_positive_num(section.read_explore_step_size(), "exploreStepSize")?;
    check_param_as_positive_num(section.read_downsize_ratio(), "downsizeRatio")?;
    check_param_as_probability(section.read_chance_of_exploration(), "explorationProbability")?;
    check_param_as_probability(section.read_weight_of_latest_metric(), "weightOfLatestMetric")?;
    Ok(Self {
      lower_bound: section.read_lower_bound(),
      upper_bound: section.read_upper_bound(),
      chance_of_scaling_down_when_full: section.read_chance_of_ramping_down_when_full(),
      action_interval: section.read_action_interval(),
      num_of_adjacent_sizes_to_consider_during_optimization: section.read_optimization_range(),
      explore_step_size: section.read_explore_step_size(),
      downsize_ratio: section.read_downsize_ratio(),
      downsize_after_underutilized_for: section.read_downsize_after_underutilized_for(),
      exploration_probability: section.read_chance_of_exploration(),
      weight_of_latest_metric: section.read_weight_of_latest_metric(),
      clock: None,
      state: Arc::new(LockCell::new(
        SpinLockFactory.new_lock(),
        "DefaultOptimalSizeExploringResizer::state",
        ExploringState::new(),
      )),
    })
  }

  /// Creates a resizer with the constructor defaults of Pekko's
  /// `DefaultOptimalSizeExploringResizer()` (`upper_bound = 30`).
  #[must_use]
  pub fn defaults() -> Self {
    Self {
      lower_bound: 1,
      upper_bound: 30,
      chance_of_scaling_down_when_full: 0.2,
      action_interval: Duration::from_secs(5),
      num_of_adjacent_sizes_to_consider_during_optimization: 16,
      explore_step_size: 0.1,
      downsize_ratio: 0.8,
      downsize_after_underutilized_for: Duration::from_secs(72 * 3600),
      exploration_probability: 0.4,
      weight_of_latest_metric: 0.5,
      clock: None,
      state: Arc::new(LockCell::new(
        SpinLockFactory.new_lock(),
        "DefaultOptimalSizeExploringResizer::state",
        ExploringState::new(),
      )),
    }
  }

  /// Creates a new resizer with the same configuration and a fresh empty state.
  #[must_use]
  pub(crate) fn fresh_copy(&self) -> Self {
    Self {
      lower_bound: self.lower_bound,
      upper_bound: self.upper_bound,
      chance_of_scaling_down_when_full: self.chance_of_scaling_down_when_full,
      action_interval: self.action_interval,
      num_of_adjacent_sizes_to_consider_during_optimization: self.num_of_adjacent_sizes_to_consider_during_optimization,
      explore_step_size: self.explore_step_size,
      downsize_ratio: self.downsize_ratio,
      downsize_after_underutilized_for: self.downsize_after_underutilized_for,
      exploration_probability: self.exploration_probability,
      weight_of_latest_metric: self.weight_of_latest_metric,
      clock: self.clock.clone(),
      state: Arc::new(LockCell::new(
        SpinLockFactory.new_lock(),
        "DefaultOptimalSizeExploringResizer::state",
        ExploringState::new(),
      )),
    }
  }

  /// Attaches a monotonic [`Clock`] used instead of the execution host's clock.
  #[must_use]
  pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
    self.clock = Some(clock);
    self
  }

  /// The lower bound of the pool size.
  #[must_use]
  pub const fn lower_bound(&self) -> u32 {
    self.lower_bound
  }

  /// The upper bound of the pool size.
  #[must_use]
  pub const fn upper_bound(&self) -> u32 {
    self.upper_bound
  }

  /// Probability of ramping down when exploring while fully utilized.
  #[must_use]
  pub const fn chance_of_scaling_down_when_full(&self) -> f64 {
    self.chance_of_scaling_down_when_full
  }

  /// Minimum interval between resize attempts.
  #[must_use]
  pub const fn action_interval(&self) -> Duration {
    self.action_interval
  }

  /// Number of adjacent pool sizes considered during optimization.
  #[must_use]
  pub const fn num_of_adjacent_sizes_to_consider_during_optimization(&self) -> u32 {
    self.num_of_adjacent_sizes_to_consider_during_optimization
  }

  /// Ratio between the maximum exploration step size and the current pool size.
  #[must_use]
  pub const fn explore_step_size(&self) -> f64 {
    self.explore_step_size
  }

  /// Ratio applied to highest utilization when downsizing.
  #[must_use]
  pub const fn downsize_ratio(&self) -> f64 {
    self.downsize_ratio
  }

  /// Duration of continuous underutilization before downsizing triggers.
  #[must_use]
  pub const fn downsize_after_underutilized_for(&self) -> Duration {
    self.downsize_after_underutilized_for
  }

  /// Probability of choosing exploration over optimization when fully utilized.
  #[must_use]
  pub const fn exploration_probability(&self) -> f64 {
    self.exploration_probability
  }

  /// Weight of the latest throughput sample in exponential smoothing.
  #[must_use]
  pub const fn weight_of_latest_metric(&self) -> f64 {
    self.weight_of_latest_metric
  }

  /// Returns a snapshot of the current [`ResizeRecord`].
  #[must_use]
  pub fn record(&self) -> ResizeRecord {
    self.state.with(|state| state.record)
  }

  /// Replaces the current [`ResizeRecord`].
  pub fn set_record(&self, record: ResizeRecord) {
    self.state.with(|state| state.record = record);
  }

  /// Returns a snapshot of the recorded performance log (pool size to mean
  /// processing duration per message).
  #[must_use]
  pub fn performance_log(&self) -> BTreeMap<i32, Duration> {
    self.state.with(|state| state.performance_log.clone())
  }

  /// Replaces the recorded performance log.
  pub fn set_performance_log(&self, log: BTreeMap<i32, Duration>) {
    let previous = self.state.with(|state| mem::replace(&mut state.performance_log, log));
    drop(previous);
  }

  /// Returns whether exploration is currently suppressed.
  #[must_use]
  pub fn stop_exploring(&self) -> bool {
    self.state.with(|state| state.stop_exploring)
  }

  /// Sets whether exploration is suppressed.
  pub fn set_stop_exploring(&self, stop: bool) {
    self.state.with(|state| state.stop_exploring = stop);
  }

  fn now(&self) -> Duration {
    match &self.clock {
      | Some(clock) => clock.monotonic(),
      | None => execution_host::wait_time().unwrap_or(Duration::ZERO),
    }
  }

  fn policy(&self) -> OptimalResizerPolicy {
    OptimalResizerPolicy::new(
      self.lower_bound,
      self.upper_bound,
      duration_to_nanos(self.action_interval),
      duration_to_nanos(self.downsize_after_underutilized_for),
    )
  }

  fn optimize_from_log(&self, log: &BTreeMap<i32, Duration>, current_size: i32) -> i32 {
    let each_side = (self.num_of_adjacent_sizes_to_consider_during_optimization / 2) as usize;
    let left_boundary = log.range(..current_size).rev().take(each_side).last().map_or(current_size, |(size, _)| *size);
    let right_boundary = log.range(current_size..).take(each_side).last().map_or(current_size, |(size, _)| *size);
    let Some((&optimal_size, _)) = log.range(left_boundary..=right_boundary).min_by_key(|(_, duration)| *duration)
    else {
      return 0;
    };
    OptimalResizerPolicy::optimize_movement(current_size, optimal_size)
  }

  fn explore_with_samples(&self, current_size: i32, step_sample: u64, scale_down_sample: f64) -> i32 {
    let max_step = ceil_to_int(f64::from(current_size) * self.explore_step_size);
    let sampled = if max_step <= 1 { 0 } else { (step_sample % (max_step as u64)) as i32 };
    OptimalResizerPolicy::explore_delta(sampled, scale_down_sample < self.chance_of_scaling_down_when_full)
  }
}

impl Resizer for DefaultOptimalSizeExploringResizer {
  fn is_time_for_resize(&self, _message_counter: u64) -> Result<bool, ActorError> {
    let now_nanos = duration_to_nanos(self.now());
    let check_time_nanos = self.state.with(|state| state.record.check_time().map(duration_to_nanos));
    Ok(self.policy().is_time_for_resize(check_time_nanos, now_nanos))
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let current_size = len_as_int(current_routees.len());
    let now_nanos = duration_to_nanos(self.now());
    let explore_roll = random_f64();
    let step_sample = execution_host::random_u64();
    let scale_down_roll = random_f64();
    let policy = self.policy();
    let proposed_change = self.state.with(|state| {
      let streak = state.record.underutilization_streak();
      let action = policy.select_action(
        streak.map(UnderUtilizationStreak::to_snapshot),
        now_nanos,
        state.performance_log.is_empty(),
        state.stop_exploring,
        explore_roll < self.exploration_probability,
      );
      match action {
        | OptimalResizerAction::Downsize => {
          let highest = streak.map_or(0, |s| s.highest_utilization());
          let downsize_to = (f64::from(highest) * self.downsize_ratio) as i32;
          OptimalResizerPolicy::downsize_delta(current_size, downsize_to)
        },
        | OptimalResizerAction::NoChange => 0,
        | OptimalResizerAction::Explore => self.explore_with_samples(current_size, step_sample, scale_down_roll),
        | OptimalResizerAction::Optimize => self.optimize_from_log(&state.performance_log, current_size),
      }
    });
    Ok(policy.clamp_delta(current_size, proposed_change))
  }

  fn clamp(&self, proposed_size: i32) -> i32 {
    self.policy().clamp_size(proposed_size)
  }

  fn as_optimal_size_exploring(&self) -> Option<&dyn OptimalSizeExploringResizer> {
    Some(self)
  }
}

impl OptimalSizeExploringResizer for DefaultOptimalSizeExploringResizer {
  fn report_message_count(&self, current_routees: &[Routee], message_counter: u64) -> Result<(), ActorError> {
    let now = self.now();
    let now_nanos = duration_to_nanos(now);
    let current_size_u32 = u32::try_from(current_routees.len()).unwrap_or(u32::MAX);
    let current_size_i32 = len_as_int(current_routees.len());
    let mut total_queue_length: u64 = 0;
    let mut utilized: u32 = 0;
    for routee in current_routees {
      let count = messages_in_routee(routee);
      total_queue_length = total_queue_length.saturating_add(count as u64);
      if count > 0 {
        utilized = utilized.saturating_add(1);
      }
    }
    let fully_utilized = utilized == current_size_u32;

    self.state.with(|state| {
      let prev_streak = state.record.underutilization_streak();
      let new_streak = OptimalResizerPolicy::next_underutilization_streak(
        prev_streak.map(UnderUtilizationStreak::to_snapshot),
        now_nanos,
        utilized,
        current_size_u32,
      )
      .map(UnderUtilizationStreak::from_snapshot);

      let processed = OptimalResizerPolicy::processed_messages(
        state.record.message_count(),
        message_counter,
        state.record.total_queue_length(),
        total_queue_length,
      );

      if OptimalResizerPolicy::should_record_performance(
        fully_utilized,
        prev_streak.is_some(),
        state.record.check_time().is_some(),
        processed,
      ) {
        if let (Some(prev_check), Some(total_processed)) = (state.record.check_time(), processed) {
          let elapsed_nanos = duration_to_nanos(now.saturating_sub(prev_check));
          let latest_nanos = (elapsed_nanos as f64) / (total_processed as f64);
          let updated_nanos = match state.performance_log.get(&current_size_i32) {
            | Some(old_speed) => {
              let old_nanos = duration_to_nanos(*old_speed) as f64;
              old_nanos * (1.0 - self.weight_of_latest_metric) + latest_nanos * self.weight_of_latest_metric
            },
            | None => latest_nanos,
          };
          let clamped = if updated_nanos.is_finite() && updated_nanos >= 0.0 { updated_nanos as u64 } else { 0 };
          state.performance_log.insert(current_size_i32, Duration::from_nanos(clamped));
        }
      }

      state.record = ResizeRecord::new(new_streak, message_counter, total_queue_length, Some(now));
    });
    Ok(())
  }
}

impl Clone for DefaultOptimalSizeExploringResizer {
  fn clone(&self) -> Self {
    Self {
      lower_bound: self.lower_bound,
      upper_bound: self.upper_bound,
      chance_of_scaling_down_when_full: self.chance_of_scaling_down_when_full,
      action_interval: self.action_interval,
      num_of_adjacent_sizes_to_consider_during_optimization: self.num_of_adjacent_sizes_to_consider_during_optimization,
      explore_step_size: self.explore_step_size,
      downsize_ratio: self.downsize_ratio,
      downsize_after_underutilized_for: self.downsize_after_underutilized_for,
      exploration_probability: self.exploration_probability,
      weight_of_latest_metric: self.weight_of_latest_metric,
      clock: self.clock.clone(),
      state: Arc::clone(&self.state),
    }
  }
}

impl PartialEq for DefaultOptimalSizeExploringResizer {
  fn eq(&self, other: &Self) -> bool {
    self.lower_bound == other.lower_bound
      && self.upper_bound == other.upper_bound
      && self.chance_of_scaling_down_when_full == other.chance_of_scaling_down_when_full
      && self.action_interval == other.action_interval
      && self.num_of_adjacent_sizes_to_consider_during_optimization
        == other.num_of_adjacent_sizes_to_consider_during_optimization
      && self.explore_step_size == other.explore_step_size
      && self.downsize_ratio == other.downsize_ratio
      && self.downsize_after_underutilized_for == other.downsize_after_underutilized_for
      && self.exploration_probability == other.exploration_probability
      && self.weight_of_latest_metric == other.weight_of_latest_metric
  }
}

impl fmt::Debug for DefaultOptimalSizeExploringResizer {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("DefaultOptimalSizeExploringResizer")
      .field("lower_bound", &self.lower_bound)
      .field("upper_bound", &self.upper_bound)
      .field("chance_of_scaling_down_when_full", &self.chance_of_scaling_down_when_full)
      .field("action_interval", &self.action_interval)
      .field(
        "num_of_adjacent_sizes_to_consider_during_optimization",
        &self.num_of_adjacent_sizes_to_consider_during_optimization,
      )
      .field("explore_step_size", &self.explore_step_size)
      .field("downsize_ratio", &self.downsize_ratio)
      .field("downsize_after_underutilized_for", &self.downsize_after_underutilized_for)
      .field("exploration_probability", &self.exploration_probability)
      .field("weight_of_latest_metric", &self.weight_of_latest_metric)
      .finish()
  }
}

fn check_param_as_probability(value: f64, param_name: &str) -> Result<(), DeployError> {
  if !(0.0..=1.0).contains(&value) {
    return Err(DeployError::InvalidResizer {
      reason: format!("{param_name} must be between 0 and 1 (inclusive), was: [{value}]"),
    });
  }
  Ok(())
}

fn check_param_as_positive_num(value: f64, param_name: &str) -> Result<(), DeployError> {
  if value.is_nan() || value < 0.0 {
    return Err(DeployError::InvalidResizer { reason: format!("{param_name} must be >= 0, was: [{value}]") });
  }
  Ok(())
}

fn messages_in_routee(routee: &Routee) -> usize {
  let Routee::ActorRef(actor_ref) = routee else {
    return 0;
  };
  let Some(mailbox) = actor_ref.mailbox_endpoint() else {
    return 0;
  };
  let queued = mailbox.number_of_messages();
  if mailbox.is_started() && mailbox.is_processing_message() {
    queued.saturating_add(1)
  } else {
    queued
  }
}

fn duration_to_nanos(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn len_as_int(len: usize) -> i32 {
  i32::try_from(len).unwrap_or(i32::MAX)
}

fn ceil_to_int(value: f64) -> i32 {
  let truncated = value as i64;
  let rounded = if (truncated as f64) < value { truncated.saturating_add(1) } else { truncated };
  i32::try_from(rounded).unwrap_or(if rounded < 0 { i32::MIN } else { i32::MAX })
}

fn random_f64() -> f64 {
  const SCALE: f64 = 1.0 / ((1_u64 << 53) as f64);
  ((execution_host::random_u64() >> 11) as f64) * SCALE
}
