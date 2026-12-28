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

//! Phi accrual failure detector, its settings, and its heartbeat history (`PhiAccrualFailureDetector.scala`).
//!
//! Phi accrual failure detector (`PhiAccrualFailureDetector.scala:68-228`).

mod heartbeat_history;
mod phi_accrual_settings;

pub use heartbeat_history::HeartbeatHistory;
pub use phi_accrual_settings::PhiAccrualSettings;

use alloc::{
  format,
  string::{String, ToString},
};
use core::{
  f64::consts::{LN_10, LN_2, SQRT_2},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{LogMarker, Mdc, MdcValue, Warning},
  event::EventStream,
};
use fraktor_remote_port::RemoteClockPort;

use crate::kernel::failure_detector::{FailureDetector, FailureDetectorError};

/// Implementation of the Phi Accrual Failure Detector (Hayashibara et al.) matching
/// Apache Pekko's `PhiAccrualFailureDetector` (`PhiAccrualFailureDetector.scala:68-228`).
#[derive(Clone)]
pub struct PhiAccrualFailureDetector<C: RemoteClockPort> {
  threshold: f64,
  acceptable_heartbeat_pause_ms: f64,
  min_std_deviation_ms: f64,
  first_heartbeat: HeartbeatHistory,
  history: HeartbeatHistory,
  last_timestamp_ms: Option<u64>,
  clock: C,
  /// The interval in whole milliseconds from which a heartbeat is reported.
  growing_interval_ms: u128,
  address: String,
  event_stream: Option<EventStream>,
}

impl<C: RemoteClockPort> PhiAccrualFailureDetector<C> {
  /// Creates a `PhiAccrualFailureDetector` with validated settings and an injectable clock.
  ///
  /// # Errors
  ///
  /// Returns [`FailureDetectorError::ZeroMaxSampleSize`] if the maximum sample size is zero, which
  /// [`PhiAccrualSettings::with_max_sample_size`] already rejects.
  ///
  /// # Panics
  ///
  /// Panics if the maximum sample size is too large for [`HeartbeatHistory::new`] to reserve.
  pub fn new(settings: PhiAccrualSettings, clock: C) -> Result<Self, FailureDetectorError> {
    let mean = u64::try_from(settings.first_heartbeat_estimate.as_millis()).unwrap_or(u64::MAX).max(1);
    let std_deviation = mean / 4;
    let mut first_heartbeat = HeartbeatHistory::new(settings.max_sample_size)?;
    first_heartbeat.push(mean.saturating_sub(std_deviation));
    first_heartbeat.push(mean.saturating_add(std_deviation));
    Ok(Self {
      threshold: settings.threshold,
      acceptable_heartbeat_pause_ms: duration_to_ms_f64(settings.acceptable_heartbeat_pause),
      min_std_deviation_ms: duration_to_ms_f64(settings.min_std_deviation),
      history: first_heartbeat.clone(),
      first_heartbeat,
      last_timestamp_ms: None,
      clock,
      growing_interval_ms: settings.acceptable_heartbeat_pause.as_millis() / 3 * 2,
      address: "N/A".to_string(),
      event_stream: None,
    })
  }

  /// Publishes a [`Warning`] to `event_stream` when an interval that enters the history is at least two
  /// thirds of the acceptable heartbeat pause (`PhiAccrualFailureDetector.scala:170-180`).
  #[must_use]
  pub fn with_event_stream(mut self, event_stream: EventStream) -> Self {
    self.event_stream = Some(event_stream);
    self
  }

  /// Returns the current heartbeat interval history.
  #[must_use]
  pub const fn history(&self) -> &HeartbeatHistory {
    &self.history
  }

  /// Returns the last recorded heartbeat timestamp in milliseconds, if any.
  #[must_use]
  pub const fn last_timestamp_ms(&self) -> Option<u64> {
    self.last_timestamp_ms
  }

  /// Returns the current suspicion level `phi` (`0.0` before the first heartbeat).
  #[must_use]
  pub fn phi(&self) -> f64 {
    self.phi_at(self.now_ms())
  }

  /// Computes `phi` from `(time_diff_ms, mean_ms, std_deviation_ms)` using the logistic
  /// approximation to the normal CDF (`PhiAccrualFailureDetector.scala:215-222`).
  #[must_use]
  pub fn phi_for(time_diff_ms: i64, mean_ms: f64, std_deviation_ms: f64) -> f64 {
    let time_diff = time_diff_ms as f64;
    let y = (time_diff - mean_ms) / std_deviation_ms;
    let e = exp_f64(-y * (1.5976 + 0.070566 * y * y));
    let raw = if time_diff > mean_ms { -log10_f64(e / (1.0 + e)) } else { -log10_f64(1.0 - 1.0 / (1.0 + e)) };
    if raw == 0.0 {
      0.0
    } else {
      raw
    }
  }

  fn now_ms(&self) -> u64 {
    self.clock.now_nanos() / 1_000_000
  }

  fn phi_at(&self, timestamp_ms: u64) -> f64 {
    let Some(old_timestamp_ms) = self.last_timestamp_ms else {
      return 0.0;
    };
    let time_diff = i64::try_from(timestamp_ms.saturating_sub(old_timestamp_ms)).unwrap_or(i64::MAX);
    let std_deviation = self.history.std_deviation().max(self.min_std_deviation_ms);
    Self::phi_for(time_diff, self.history.mean() + self.acceptable_heartbeat_pause_ms, std_deviation)
  }

  fn is_available_at(&self, timestamp_ms: u64) -> bool {
    self.phi_at(timestamp_ms) < self.threshold
  }

  /// `PhiAccrualFailureDetector.scala:170-180`.
  fn record_interval(&mut self, interval_ms: u64) {
    if let Some(event_stream) = &self.event_stream {
      if u128::from(interval_ms) >= self.growing_interval_ms {
        let address = &self.address;
        let text = format!("heartbeat interval is growing too large for address {address}: {interval_ms} millis");
        // `RemoteLogMarker.failureDetectorGrowing` (`RemoteLogMarker.scala:33-34`).
        let properties = Mdc::from([("pekkoRemoteAddress".to_string(), MdcValue::from(address.as_str()))]);
        let marker = LogMarker::with_properties("pekkoFailureDetectorGrowing", properties);
        event_stream.publish(Warning::new("PhiAccrualFailureDetector".to_string(), 0, &text).with_marker(marker));
      }
    }
    self.history.push(interval_ms);
  }
}

impl<C: RemoteClockPort> FailureDetector for PhiAccrualFailureDetector<C> {
  fn is_available(&self) -> bool {
    self.is_available_at(self.now_ms())
  }

  fn is_monitoring(&self) -> bool {
    self.last_timestamp_ms.is_some()
  }

  fn heartbeat(&mut self) {
    let timestamp_ms = self.now_ms();
    match self.last_timestamp_ms {
      | None => self.history = self.first_heartbeat.clone(),
      | Some(latest) => {
        if self.is_available_at(timestamp_ms) {
          self.record_interval(timestamp_ms.saturating_sub(latest));
        }
      },
    }
    self.last_timestamp_ms = Some(timestamp_ms);
  }

  fn set_address(&mut self, address: &str) {
    self.address = address.to_string();
  }
}

fn exp_f64(value: f64) -> f64 {
  if value.is_nan() {
    return f64::NAN;
  } else if value > 709.782_712_893_384 {
    return f64::INFINITY;
  } else if value < -745.133_219_101_941_2 {
    return 0.0;
  }
  let scaled = value / LN_2;
  let k = (scaled + if scaled >= 0.0 { 0.5 } else { -0.5 }) as i64;
  let r = value - (k as f64) * LN_2;
  let (mut term, mut sum) = (1.0, 1.0);
  for n in 1..=12 {
    term *= r / (n as f64);
    sum += term;
  }
  if k >= -1022 {
    sum * f64::from_bits(((k + 1023) as u64) << 52)
  } else {
    (sum * f64::from_bits(1_u64 << 52)) * f64::from_bits(((k + 2045) as u64) << 52)
  }
}

fn log10_f64(value: f64) -> f64 {
  if value.is_nan() || value < 0.0 {
    return f64::NAN;
  } else if value == 0.0 {
    return f64::NEG_INFINITY;
  } else if value.is_infinite() {
    return f64::INFINITY;
  }
  let (mut normalized, mut exp_bias) = (value, 0_i64);
  if normalized < f64::from_bits(1_u64 << 52) {
    normalized *= f64::from_bits((1023_u64 + 54) << 52);
    exp_bias -= 54;
  }
  let bits = normalized.to_bits();
  let mut k = ((bits >> 52) & 0x7ff) as i64 - 1023 + exp_bias;
  let mut mantissa = f64::from_bits((bits & 0x000f_ffff_ffff_ffff) | (1023_u64 << 52));
  if mantissa > SQRT_2 {
    mantissa *= 0.5;
    k += 1;
  }
  let t = (mantissa - 1.0) / (mantissa + 1.0);
  let (t2, mut term, mut sum) = (t * t, t, t);
  for step in 0..8 {
    term *= t2;
    sum += term / (3.0 + 2.0 * step as f64);
  }
  ((k as f64) * LN_2 + 2.0 * sum) / LN_10
}

fn duration_to_ms_f64(duration: Duration) -> f64 {
  (duration.as_secs() as f64) * 1_000.0 + f64::from(duration.subsec_nanos()) / 1_000_000.0
}
