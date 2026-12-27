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

use super::TcpWriteAction;

#[cfg(test)]
#[path = "tcp_coalesce_policy_test.rs"]
mod tests;

/// Decides when a TCP connection should send its buffered bytes (`TcpStages.scala:282-286,342-388`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TcpCoalescePolicy {
  coalesce_writes: u32,
  write_buffer_size: usize,
  write_in_progress: bool,
  delay_pending: bool,
  delay_countdown: u32,
  previous_buffer_len: usize,
}

impl TcpCoalescePolicy {
  /// Starts idle. Zero rounds disables probing and a zero threshold always flushes.
  #[must_use]
  pub const fn new(coalesce_writes: u32, write_buffer_size: usize) -> Self {
    Self {
      coalesce_writes,
      write_buffer_size,
      write_in_progress: false,
      delay_pending: false,
      delay_countdown: 0,
      previous_buffer_len: 0,
    }
  }

  /// Maximum number of probes per batch.
  #[must_use]
  pub const fn coalesce_writes(&self) -> u32 {
    self.coalesce_writes
  }

  /// Backpressure threshold in bytes.
  #[must_use]
  pub const fn write_buffer_size(&self) -> usize {
    self.write_buffer_size
  }

  /// Whether a probe or transport write is outstanding.
  #[must_use]
  pub const fn is_write_in_progress(&self) -> bool {
    self.write_in_progress
  }

  /// Whether the outstanding operation is a delay probe.
  #[must_use]
  pub const fn is_delay_pending(&self) -> bool {
    self.delay_pending
  }

  /// Remaining rounds, including the outstanding probe.
  #[must_use]
  pub const fn delay_countdown(&self) -> u32 {
    self.delay_countdown
  }

  /// Buffer size at the start of the outstanding probe.
  #[must_use]
  pub const fn previous_buffer_len(&self) -> usize {
    self.previous_buffer_len
  }

  /// Tests capacity before appending but records the resulting length for the probe
  /// (`TcpStages.scala:474-485`).
  #[must_use]
  pub fn on_push(&mut self, before: usize, buffered_len: usize) -> TcpWriteAction {
    if self.write_in_progress {
      return TcpWriteAction::BufferOnly;
    }
    self.start_batch(before, buffered_len)
  }

  /// Ends one probe. Send if the producer went idle, the batch is full or the budget ran out.
  #[must_use]
  pub fn on_write_delay_ack(&mut self, buffered_len: usize) -> TcpWriteAction {
    if !self.delay_pending {
      return TcpWriteAction::BufferOnly;
    }
    if self.delay_countdown <= 1 || buffered_len == self.previous_buffer_len || buffered_len >= self.write_buffer_size {
      return self.flush();
    }
    self.delay_countdown = self.delay_countdown.saturating_sub(1);
    self.previous_buffer_len = buffered_len;
    TcpWriteAction::ScheduleDelay
  }

  /// Starts a fresh batch for bytes received while waiting for the transport.
  #[must_use]
  pub fn on_write_ack(&mut self, buffered_len: usize) -> TcpWriteAction {
    if !self.write_in_progress || self.delay_pending {
      return TcpWriteAction::BufferOnly;
    }
    if buffered_len == 0 {
      self.clear();
      return TcpWriteAction::MarkIdle;
    }
    self.start_batch(buffered_len, buffered_len)
  }

  /// Discards outstanding work while retaining both configuration values.
  pub fn clear(&mut self) {
    *self = Self::new(self.coalesce_writes, self.write_buffer_size);
  }

  fn start_batch(&mut self, before: usize, buffered_len: usize) -> TcpWriteAction {
    if self.coalesce_writes == 0 || before >= self.write_buffer_size {
      return self.flush();
    }
    self.write_in_progress = true;
    self.delay_pending = true;
    self.delay_countdown = self.coalesce_writes;
    self.previous_buffer_len = buffered_len;
    TcpWriteAction::ScheduleDelay
  }

  fn flush(&mut self) -> TcpWriteAction {
    self.write_in_progress = true;
    self.delay_pending = false;
    self.delay_countdown = 0;
    self.previous_buffer_len = 0;
    TcpWriteAction::FlushNow
  }
}
