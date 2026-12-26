// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/ArteryTransportShutdownSpec.scala`
//! (Pekko v2.0.0, #443).

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::shutdown::{ArteryTransportShutdown, TransportShutdownPhase};

const CONTROL_STREAM_ID: u8 = 1;
const PEER_UID: u64 = 7001;

fn assert_transport_shuts_down(scheduler_available: bool) {
  let mut t = ArteryTransportShutdown::new();
  assert!(t.register_inbound_stream(CONTROL_STREAM_ID));
  assert!(t.register_association_stream(PEER_UID, CONTROL_STREAM_ID));
  assert!(t.shutdown());
  assert_eq!(t.phase(), TransportShutdownPhase::Flushing);
  t.on_flush_finished(scheduler_available);
  if scheduler_available {
    assert_eq!(t.phase(), TransportShutdownPhase::DrainingStreams);
    t.on_stream_completed(CONTROL_STREAM_ID);
    assert_eq!(t.phase(), TransportShutdownPhase::DrainingStreams, "a stalled association stream still blocks");
    assert!(t.streams_timeout_armed());
    assert_eq!(t.transport_shutdown_count(), 0);
    t.on_streams_timeout();
  }
  assert_eq!(t.phase(), TransportShutdownPhase::ShuttingDownTransport);
  assert_eq!(t.transport_shutdown_count(), 1);
  assert!(!t.streams_timeout_armed());
  t.on_transport_shutdown_finished();
  assert_eq!(t.phase(), TransportShutdownPhase::Terminated);
  assert!(!t.shutdown());
  t.on_stream_completed(CONTROL_STREAM_ID);
  t.on_association_stream_completed(PEER_UID, CONTROL_STREAM_ID);
  t.on_streams_timeout();
  assert_eq!(t.phase(), TransportShutdownPhase::Terminated);
  assert_eq!(t.transport_shutdown_count(), 1);
  assert_eq!(t.pending_streams(), 0);
}

#[test]
fn proceed_with_transport_shutdown_when_stream_completion_times_out() {
  assert_transport_shuts_down(true);
}

#[test]
fn proceed_with_transport_shutdown_when_the_system_scheduler_is_unavailable() {
  assert_transport_shuts_down(false);
}
