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

//! The default resizer, as a value.

use fraktor_actor_kernel_domain::routing::ResizerBounds;

use super::deploy_error::DeployError;
use crate::kernel::{
  actor::supervision::ActorError,
  dispatch::mailbox::MailboxStatus,
  routing::{Resizer, Routee},
};

use alloc::format;

#[cfg(test)]
#[path = "default_resizer_test.rs"]
mod tests;

/// The resizer that grows and shrinks a pool, as a value.
///
/// Mirrors `org.apache.pekko.routing.DefaultResizer`: it resizes every
/// `messages_per_resize` messages, grows the pool by `rampup_rate` when
/// every routee is busy, shrinks it by `backoff_rate` when fewer than
/// `backoff_threshold` of them are, and keeps it between the bounds. The
/// fields are not public, so a value of this type has always passed the
/// constructor's validation; unverified input stays in `ResizerSection`.
#[derive(Clone, PartialEq, Debug)]
pub struct DefaultResizer {
  lower_bound: u32,
  upper_bound: u32,
  pressure_threshold: i32,
  rampup_rate: f64,
  backoff_threshold: f64,
  backoff_rate: f64,
  messages_per_resize: u32,
}

impl DefaultResizer {
  /// Builds a resizer, applying the original constructor's validation.
  ///
  /// Mirrors the `IllegalArgumentException`s of the original's
  /// constructor: the upper bound must be at least the lower bound,
  /// the rates must not be negative, the backoff threshold must be at
  /// most 1.0, and the messages per resize must be positive. The
  /// non-negativity of the bounds is not checked: the fields are
  /// unsigned, so a negative bound cannot be written (narrowed by
  /// the input types). The pressure
  /// threshold is signed and unchecked, as in the original, whose
  /// pressure test treats every value below one by the same branch.
  /// `NaN` rates pass, as in the original.
  ///
  /// # Errors
  ///
  /// Returns [`DeployError::InvalidResizer`] with the original's
  /// reason when a value is refused.
  pub fn new(
    lower_bound: u32,
    upper_bound: u32,
    pressure_threshold: i32,
    rampup_rate: f64,
    backoff_threshold: f64,
    backoff_rate: f64,
    messages_per_resize: u32,
  ) -> Result<Self, DeployError> {
    if upper_bound < lower_bound {
      return Err(DeployError::InvalidResizer {
        reason: format!("upperBound must be >= lowerBound, was: [{upper_bound}] < [{lower_bound}]"),
      });
    }
    // The original's bounds are `Int`s; a larger one has no pool size.
    if i32::try_from(upper_bound).is_err() {
      return Err(DeployError::InvalidResizer {
        reason: format!("upperBound must be <= {}, was [{upper_bound}]", i32::MAX),
      });
    }
    if rampup_rate < 0.0 {
      return Err(DeployError::InvalidResizer { reason: format!("rampupRate must be >= 0.0, was [{rampup_rate}]") });
    }
    if backoff_threshold > 1.0 {
      return Err(DeployError::InvalidResizer {
        reason: format!("backoffThreshold must be <= 1.0, was [{backoff_threshold}]"),
      });
    }
    if backoff_rate < 0.0 {
      return Err(DeployError::InvalidResizer { reason: format!("backoffRate must be >= 0.0, was [{backoff_rate}]") });
    }
    if messages_per_resize == 0 {
      return Err(DeployError::InvalidResizer {
        reason: format!("messagesPerResize must be > 0, was [{messages_per_resize}]"),
      });
    }
    Ok(Self {
      lower_bound,
      upper_bound,
      pressure_threshold,
      rampup_rate,
      backoff_threshold,
      backoff_rate,
      messages_per_resize,
    })
  }

  /// The lower bound of the pool size.
  #[must_use]
  pub fn lower_bound(&self) -> u32 {
    self.lower_bound
  }

  /// The upper bound of the pool size.
  #[must_use]
  pub fn upper_bound(&self) -> u32 {
    self.upper_bound
  }

  /// The pressure threshold.
  #[must_use]
  pub fn pressure_threshold(&self) -> i32 {
    self.pressure_threshold
  }

  /// The ramp-up rate.
  #[must_use]
  pub fn rampup_rate(&self) -> f64 {
    self.rampup_rate
  }

  /// The backoff threshold.
  #[must_use]
  pub fn backoff_threshold(&self) -> f64 {
    self.backoff_threshold
  }

  /// The backoff rate.
  #[must_use]
  pub fn backoff_rate(&self) -> f64 {
    self.backoff_rate
  }

  /// The number of messages between resizes.
  #[must_use]
  pub fn messages_per_resize(&self) -> u32 {
    self.messages_per_resize
  }

  /// The resizer with every value at its default.
  ///
  /// Mirrors `DefaultResizer()` with the defaults of reference.conf:
  /// lower 1, upper 10, pressure 1, rampup 0.2, backoff threshold 0.3,
  /// backoff rate 0.1, messages per resize 10.
  #[must_use]
  pub fn defaults() -> Self {
    Self {
      lower_bound: 1,
      upper_bound: 10,
      pressure_threshold: 1,
      rampup_rate: 0.2,
      backoff_threshold: 0.3,
      backoff_rate: 0.1,
      messages_per_resize: 10,
    }
  }
}

impl DefaultResizer {
  /// Returns the change of the pool size this resizer asks for: positive
  /// adds routees, negative removes them.
  ///
  /// Mirrors `DefaultResizer.capacity`: the change [`Self::filter`]
  /// proposes for the current pressure, corrected so that the pool ends
  /// between the bounds.
  #[must_use]
  pub fn capacity(&self, routees: &[Routee]) -> i32 {
    let current_size = len_as_int(routees.len());
    let press = self.pressure(routees);
    let delta = self.filter(press, current_size);
    self.bounds().clamp_delta(current_size, delta)
  }

  fn bounds(&self) -> ResizerBounds {
    ResizerBounds::new(self.lower_bound, self.upper_bound, self.messages_per_resize)
  }

  /// Returns the number of busy routees, between 0 and the number of
  /// routees.
  ///
  /// Mirrors `DefaultResizer.pressure`. For a started actor, a routee is
  /// busy when, for a pressure threshold of 1, its mailbox is scheduled
  /// and holds messages; below 1, its mailbox is scheduled and it is
  /// processing a message; above 1, its mailbox holds at least the
  /// threshold of messages. For an actor that has not started yet (the
  /// original's cell that is not an `ActorCell`), it is busy, for 1, when
  /// its mailbox holds messages; below 1, always; above 1, as for a started
  /// one. A routee that is not an actor with a mailbox is never busy.
  #[must_use]
  pub fn pressure(&self, routees: &[Routee]) -> i32 {
    let busy = routees.iter().filter(|routee| self.is_busy(routee)).count();
    len_as_int(busy)
  }

  /// Returns the change of the capacity proposed for `pressure` busy
  /// routees out of `capacity`.
  ///
  /// Mirrors `DefaultResizer.filter`: [`Self::rampup`] plus
  /// [`Self::backoff`].
  #[must_use]
  pub fn filter(&self, pressure: i32, capacity: i32) -> i32 {
    self.rampup(pressure, capacity).wrapping_add(self.backoff(pressure, capacity))
  }

  /// Returns the increase of the capacity proposed for `pressure` busy
  /// routees out of `capacity`: none unless every routee is busy, and then
  /// `rampup_rate` of the capacity, rounded up.
  ///
  /// Mirrors `DefaultResizer.rampup`.
  #[must_use]
  pub fn rampup(&self, pressure: i32, capacity: i32) -> i32 {
    if pressure < capacity {
      0
    } else {
      ceil_to_int(self.rampup_rate * f64::from(capacity))
    }
  }

  /// Returns the decrease of the capacity (a negative number or 0)
  /// proposed for `pressure` busy routees out of `capacity`: when fewer
  /// than `backoff_threshold` of the routees are busy, `backoff_rate` of
  /// the capacity, rounded toward the larger decrease.
  ///
  /// Mirrors `DefaultResizer.backoff`. A threshold or a rate of 0 or less
  /// never backs off.
  #[must_use]
  pub fn backoff(&self, pressure: i32, capacity: i32) -> i32 {
    if self.backoff_threshold > 0.0
      && self.backoff_rate > 0.0
      && capacity > 0
      && f64::from(pressure) / f64::from(capacity) < self.backoff_threshold
    {
      floor_to_int(-self.backoff_rate * f64::from(capacity))
    } else {
      0
    }
  }

  fn is_busy(&self, routee: &Routee) -> bool {
    let Routee::ActorRef(actor_ref) = routee else {
      return false;
    };
    let Some(mailbox) = actor_ref.mailbox_endpoint() else {
      return false;
    };
    let threshold = self.pressure_threshold;
    if mailbox.is_started() {
      match threshold {
        | 1 => MailboxStatus::is_scheduled_in(mailbox.current_status()) && mailbox.has_messages(),
        | i if i < 1 => mailbox.is_processing_message(),
        | _ => reaches_threshold(mailbox.number_of_messages(), threshold),
      }
    } else {
      match threshold {
        | 1 => mailbox.has_messages(),
        | i if i < 1 => true,
        | _ => reaches_threshold(mailbox.number_of_messages(), threshold),
      }
    }
  }
}

impl Resizer for DefaultResizer {
  /// Mirrors `DefaultResizer.isTimeForResize`: every `messages_per_resize`
  /// messages, starting with the initial resize.
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(self.bounds().is_time_for_resize(message_counter))
  }

  /// Mirrors `DefaultResizer.resize`, which is [`DefaultResizer::capacity`].
  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(self.capacity(current_routees))
  }

  /// Mirrors `DefaultResizer.clamp`: the proposed size kept between the
  /// lower and the upper bound.
  fn clamp(&self, proposed_size: i32) -> i32 {
    self.bounds().clamp_size(proposed_size)
  }
}

/// A count as the original's `Int`, which never holds more routees than
/// `Int.MaxValue`.
fn len_as_int(len: usize) -> i32 {
  i32::try_from(len).unwrap_or(i32::MAX)
}

/// Whether `count` messages reach a threshold above 1, as the original
/// compares `numberOfMessages >= threshold` in `Int`.
fn reaches_threshold(count: usize, threshold: i32) -> bool {
  len_as_int(count) >= threshold
}

/// `math.ceil(value).toInt`: rounds up, then converts as the JVM does
/// (`NaN` to 0, out of range to the nearest bound). `core` has no `ceil`.
fn ceil_to_int(value: f64) -> i32 {
  let truncated = value as i64;
  let rounded = if (truncated as f64) < value { truncated.saturating_add(1) } else { truncated };
  saturate_to_int(rounded)
}

/// `math.floor(value).toInt`: rounds down, then converts as the JVM does.
fn floor_to_int(value: f64) -> i32 {
  let truncated = value as i64;
  let rounded = if (truncated as f64) > value { truncated.saturating_sub(1) } else { truncated };
  saturate_to_int(rounded)
}

fn saturate_to_int(value: i64) -> i32 {
  i32::try_from(value).unwrap_or(if value < 0 { i32::MIN } else { i32::MAX })
}
