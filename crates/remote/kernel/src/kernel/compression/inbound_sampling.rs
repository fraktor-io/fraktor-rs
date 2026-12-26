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

//! The hit sampling that all inbound ordinary-message connections share (`Codecs.scala:398-409,422,491,580-595`).

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_remote_kernel_domain::compression_table::HitSampler;
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};

use crate::kernel::timer::{RemoteTimerSignal, SchedulerRemoteTimer};

/// Counts the frames of the inbound ordinary-message stream and picks the ones whose compression hits
/// are recorded.
///
/// One system has one of these. In Pekko, a single `Decoder` behind a `MergeHub` reads the ordinary
/// messages of every peer (`ArteryTcpTransport.scala:407-431`), so the rate of all peers together
/// chooses the mask. The owner of the inbound connections passes it to each
/// [`InboundConnection::receive`](crate::kernel::connection::InboundConnection::receive). The tables
/// and their advertisements stay with the association of each peer.
///
/// A new incarnation of a peer, a quarantine, and the end of an outbound lane leave it alone. Only the
/// restart of the inbound streams starts it anew.
#[derive(Debug)]
pub struct InboundSampling<T, C> {
  sampler: HitSampler,
  running: bool,
  timers: T,
  clock: C,
}

impl<T, C> InboundSampling<T, C>
where
  T: RemoteTimerPort,
  C: RemoteClockPort,
{
  /// Starts a sampling window and its tick (`preStart`). Pekko schedules the tick whether or not
  /// compression is enabled (`Codecs.scala:407-409`).
  #[must_use]
  pub fn new(timers: T, clock: C) -> Self {
    let mut sampling = Self { sampler: HitSampler::new(clock.now_nanos()), running: true, timers, clock };
    sampling.schedule_tick();
    sampling
  }

  /// The window and the mask.
  #[must_use]
  pub const fn sampler(&self) -> &HitSampler {
    &self.sampler
  }

  /// The timer port.
  #[must_use]
  pub const fn timers(&self) -> &T {
    &self.timers
  }

  /// A timer fired. [`TimerKey::SamplingTick`] adapts the mask to the rate since the last tick
  /// (`Codecs.scala:580-595`) while the inbound streams run; the other keys belong to the associations.
  pub fn on_timer(&mut self, key: TimerKey) {
    if self.running && key == TimerKey::SamplingTick {
      self.sampler = self.sampler.on_tick(self.clock.now_nanos());
    }
  }

  /// The inbound streams ended, so the tick is cancelled.
  pub fn stop(&mut self) {
    self.running = false;
    self.timers.cancel(TimerKey::SamplingTick);
  }

  /// The inbound streams restarted after [`Self::stop`]: their new decoder samples from zero. Does
  /// nothing while they run.
  pub fn restart(&mut self) {
    if self.running {
      return;
    }
    self.running = true;
    self.sampler = HitSampler::new(self.clock.now_nanos());
    self.schedule_tick();
  }

  /// Counts one frame and returns whether its hits are recorded when compression is `enabled`
  /// (`Codecs.scala:422,491`).
  pub(crate) const fn count_frame(&mut self, enabled: bool) -> bool {
    let (next, record) = self.sampler.record_message(enabled);
    self.sampler = next;
    record
  }

  fn schedule_tick(&mut self) {
    let window = Duration::from_nanos(HitSampler::NANOS_PER_SECOND);
    self.timers.schedule_with_fixed_delay(TimerKey::SamplingTick, window);
  }
}

impl<C> InboundSampling<SchedulerRemoteTimer, C>
where
  C: RemoteClockPort,
{
  /// Takes a signal that the scheduler sent to the owner, and runs [`on_timer`](Self::on_timer) when
  /// its timer still counts. The owner may pass the signals of all its timers: one that fired for another
  /// timer changes nothing.
  ///
  /// # Errors
  ///
  /// The [`ScheduleError`] with which the scheduler refused a timer of the owner. The owner then ends the inbound
  /// streams, as a stage of Pekko fails.
  pub fn receive_timer(&mut self, signal: &RemoteTimerSignal) -> Result<(), ScheduleError> {
    if let Some(key) = self.timers.accept(signal)? {
      self.on_timer(key);
    }
    Ok(())
  }
}
