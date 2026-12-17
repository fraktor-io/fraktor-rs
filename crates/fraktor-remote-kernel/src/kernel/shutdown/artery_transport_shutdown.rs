// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sans-IO coordinated Artery transport shutdown (`ArteryTransport.scala:643-705`).

use alloc::collections::BTreeSet;

use super::TransportShutdownPhase;

/// Coordinates `ArteryTransport.shutdown`: flush, kill switch, stream draining bounded by
/// `shutdown-streams-timeout`, and exactly one `shutdownTransport`.
#[derive(Debug, Clone, Default)]
pub struct ArteryTransportShutdown {
  phase: TransportShutdownPhase,
  /// Pending stream completions: `(Some(peer_uid), queue_index)` per association stream and
  /// `(None, stream_id)` per inbound stream (`ArteryTransport.streamsCompleted`).
  pending_streams: BTreeSet<(Option<u64>, u8)>,
  streams_timeout_armed: bool,
  transport_shutdown_count: u32,
}

impl ArteryTransportShutdown {
  /// Creates a running transport with no inbound streams.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      phase: TransportShutdownPhase::Running,
      pending_streams: BTreeSet::new(),
      streams_timeout_armed: false,
      transport_shutdown_count: 0,
    }
  }

  /// Current shutdown phase.
  #[must_use]
  pub const fn phase(&self) -> TransportShutdownPhase {
    self.phase
  }

  /// Number of `shutdownTransport` invocations, which never exceeds one.
  #[must_use]
  pub const fn transport_shutdown_count(&self) -> u32 {
    self.transport_shutdown_count
  }

  /// Whether the `shutdown-streams-timeout` timer is armed.
  #[must_use]
  pub const fn streams_timeout_armed(&self) -> bool {
    self.streams_timeout_armed
  }

  /// Number of association and inbound streams that have not completed yet.
  #[must_use]
  pub fn pending_streams(&self) -> usize {
    self.pending_streams.len()
  }

  /// Registers a materialized inbound stream (`updateStreamMatValues`) while running.
  pub fn register_inbound_stream(&mut self, stream_id: u8) -> bool {
    self.phase == TransportShutdownPhase::Running && self.pending_streams.insert((None, stream_id))
  }

  /// Registers a materialized outbound stream of the association to `peer_uid`, which shutdown
  /// awaits before inbound streams (`Association.streamsCompleted`).
  pub fn register_association_stream(&mut self, peer_uid: u64, queue_index: u8) -> bool {
    self.phase == TransportShutdownPhase::Running && self.pending_streams.insert((Some(peer_uid), queue_index))
  }

  /// Starts shutdown and flushing; returns `false` when shutdown already started, in which case
  /// the caller completes immediately (`hasBeenShutdown.compareAndSet(false, true)`).
  pub fn shutdown(&mut self) -> bool {
    if self.phase != TransportShutdownPhase::Running {
      return false;
    }
    self.phase = TransportShutdownPhase::Flushing;
    true
  }

  /// Flushing finished, successfully or not; pulls the kill switch and waits for streams.
  ///
  /// `timeout_scheduled` is `false` when the scheduler rejected `shutdown-streams-timeout`, in
  /// which case transport shutdown proceeds immediately.
  pub fn on_flush_finished(&mut self, timeout_scheduled: bool) {
    if self.phase != TransportShutdownPhase::Flushing {
      return;
    }
    if self.pending_streams.is_empty() || !timeout_scheduled {
      self.begin_transport_shutdown();
    } else {
      self.phase = TransportShutdownPhase::DrainingStreams;
      self.streams_timeout_armed = true;
    }
  }

  /// An inbound stream completed; the last pending stream starts transport shutdown while draining.
  pub fn on_stream_completed(&mut self, stream_id: u8) {
    self.complete_stream((None, stream_id));
  }

  /// An association outbound stream completed (`Association.streamsCompleted`).
  pub fn on_association_stream_completed(&mut self, peer_uid: u64, queue_index: u8) {
    self.complete_stream((Some(peer_uid), queue_index));
  }

  fn complete_stream(&mut self, key: (Option<u64>, u8)) {
    self.pending_streams.remove(&key);
    if self.phase == TransportShutdownPhase::DrainingStreams && self.pending_streams.is_empty() {
      self.begin_transport_shutdown();
    }
  }

  /// `shutdown-streams-timeout` elapsed; stalled streams no longer block transport shutdown.
  pub fn on_streams_timeout(&mut self) {
    if self.phase == TransportShutdownPhase::DrainingStreams {
      self.begin_transport_shutdown();
    }
  }

  /// `shutdownTransport` finished, successfully or not (`recover { case _ => Done }`).
  pub fn on_transport_shutdown_finished(&mut self) {
    if self.phase == TransportShutdownPhase::ShuttingDownTransport {
      self.phase = TransportShutdownPhase::Terminated;
    }
  }

  fn begin_transport_shutdown(&mut self) {
    self.streams_timeout_armed = false;
    self.transport_shutdown_count = self.transport_shutdown_count.saturating_add(1);
    self.phase = TransportShutdownPhase::ShuttingDownTransport;
  }
}
