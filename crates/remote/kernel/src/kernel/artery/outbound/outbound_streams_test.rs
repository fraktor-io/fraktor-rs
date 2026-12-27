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

use alloc::{boxed::Box, string::String, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_kernel::kernel::{actor::scheduler::InlineTaskExecutor, bytes::byte_string::ByteString, sync::Arc};
use fraktor_remote_kernel_domain::{
  association_state::OutboundSendDecision, framing::StreamId, outbound_stream::OutboundStreamEnd,
};
use fraktor_remote_port::{
  tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpObserver},
  RemoteClockPort,
};
use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::{AbruptTerminationError, StreamError},
  materializer::StreamMaterializer,
};

use super::{super::*, ending, LaneClaim, OutboundLane};
use crate::kernel::artery::{
  artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings, ArteryValues},
  tcp::ConnectionFlows,
};

struct NoConnections;

impl RemoteTcpConnectorPort for NoConnections {
  fn connect(&self, _: &ConnectTarget, _: Box<dyn RemoteTcpObserver>) {
    panic!("a stream without a system connects");
  }
}

struct Frozen;

impl RemoteClockPort for Frozen {
  fn now_nanos(&self) -> u64 {
    0
  }
}

#[derive(Default)]
struct Dropped(AtomicUsize);

impl OutboundListener<u8> for Dropped {
  fn dropped(&self, _: StreamId, pending: Vec<u8>) {
    self.0.fetch_add(pending.len(), Ordering::SeqCst);
  }

  fn restarts(&self, _: StreamId, _: Option<&StreamError>) {}

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }

  fn terminate(&self, _: StreamId, cause: &StreamError) {
    panic!("{cause}");
  }
}

fn streams(has_large_stream: bool) -> (Arc<OutboundStreams<u8>>, Arc<Dropped>, TransportKillSwitch) {
  streams_with(has_large_stream, 1)
}

fn streams_with(
  has_large_stream: bool,
  outbound_lanes: usize,
) -> (Arc<OutboundStreams<u8>>, Arc<Dropped>, TransportKillSwitch) {
  let advanced = AdvancedValues { outbound_message_queue_size: 2, outbound_lanes, ..AdvancedValues::default() };
  let advanced = AdvancedSettings::new(advanced).expect("valid settings");
  let settings = ArterySettings::from_values(ArteryValues::default(), advanced).expect("valid settings");
  let flows = ConnectionFlows::new(Arc::new(NoConnections), None, settings.clone()).expect("no TLS");
  let (dropped, switch) = (Arc::new(Dropped::default()), TransportKillSwitch::new());
  let streams = OutboundStreams::new(
    OutboundTransport::new(flows, settings, "peer", 1),
    switch.clone(),
    |_| Flow::from_function(|byte: u8| ByteString::from_array(&[byte], 0, 1)),
    Arc::clone(&dropped) as Arc<dyn OutboundListener<u8>>,
    (StreamMaterializer::defaults(), Arc::new(InlineTaskExecutor::new())),
    Frozen,
    has_large_stream,
  );
  (streams, dropped, switch)
}

#[test]
fn a_stream_takes_messages_before_it_starts() {
  let (streams, dropped, _) = streams(false);
  assert_eq!(streams.offer(OutboundSendDecision::ORDINARY_QUEUE_INDEX, 1), Ok(()));
  assert_eq!(streams.offer(OutboundSendDecision::ORDINARY_QUEUE_INDEX, 2), Ok(()));
  assert_eq!(streams.offer(OutboundSendDecision::ORDINARY_QUEUE_INDEX, 3), Err((OutboundOfferError::Full, 3)));
  assert_eq!(streams.offer(OutboundSendDecision::LARGE_QUEUE_INDEX, 4), Err((OutboundOfferError::Disabled, 4)));
  assert_eq!(dropped.0.load(Ordering::SeqCst), 0);
}

#[test]
fn a_removed_association_gives_its_messages_back() {
  let (streams, dropped, _) = streams(false);
  assert_eq!(streams.offer(OutboundSendDecision::CONTROL_QUEUE_INDEX, 1), Ok(()));
  assert_eq!(streams.offer(OutboundSendDecision::ORDINARY_QUEUE_INDEX, 2), Ok(()));
  streams.remove();
  assert_eq!(dropped.0.load(Ordering::SeqCst), 2);
  assert_eq!(streams.offer(OutboundSendDecision::CONTROL_QUEUE_INDEX, 3), Err((OutboundOfferError::Removed, 3)));
  assert_eq!(streams.offer(OutboundSendDecision::LARGE_QUEUE_INDEX, 4), Err((OutboundOfferError::Disabled, 4)));
}

#[test]
fn the_flush_reaches_each_enabled_stream() {
  let count = |has_large, excludes_control| {
    let (streams, ..) = streams(has_large);
    streams.send_to_running(excludes_control, || 0)
  };
  assert_eq!([count(true, false), count(false, false), count(true, true)], [3, 2, 2]);
}

#[test]
fn no_stream_starts_after_the_shutdown_has_begun() {
  let (streams, _, switch) = streams(true);
  assert!(switch.begin_shutdown());
  let refusal = streams.associate().expect_err("the transport shuts down");
  assert!(refusal.downcast_ref::<TransportShutdownError>().is_some(), "{refusal}");
}

/// One caller has the claim of the control stream and nothing else yet when another caller comes.
#[test]
fn no_stream_overtakes_the_first_start_of_the_control_stream() {
  let (streams, _, switch) = streams(true);
  let claim = LaneClaim::waiting(&streams.lanes[0], &switch).expect("no shutdown").expect("the control stream waits");
  assert!(streams.associate().is_ok(), "the first caller starts all streams");
  let has_run = || streams.lanes.each_ref().map(OutboundLane::has_run);
  assert_eq!(has_run(), [false; 3], "a stream runs before the control stream");
  drop(claim);
  assert!(streams.lanes.iter().all(|lane| matches!(LaneClaim::waiting(lane, &switch), Ok(Some(_)))));
}

#[test]
fn each_lane_has_a_queue_of_its_own() {
  let (streams, dropped, _) = streams_with(false, 3);
  let first = OutboundSendDecision::ORDINARY_QUEUE_INDEX;
  for lane in first..first + 3 {
    assert_eq!(streams.offer(lane, 1), Ok(()));
    assert_eq!(streams.offer(lane, 2), Ok(()));
    assert_eq!(streams.offer(lane, 3), Err((OutboundOfferError::Full, 3)));
  }
  assert_eq!([streams.send_to_running(false, || 0), streams.send_to_running(true, || 0)], [4, 3]);
  streams.remove();
  assert_eq!(dropped.0.load(Ordering::SeqCst), 7, "six messages of the lanes, one of the control stream");
  assert_eq!(streams.offer(first + 2, 4), Err((OutboundOfferError::Removed, 4)));
}

#[test]
#[should_panic(expected = "there is no outbound queue with the index 3")]
fn a_lane_that_does_not_exist_is_a_mistake_of_the_caller() {
  let (streams, ..) = streams(true);
  assert!(streams.offer(3, 1).is_err());
}

#[test]
fn the_reason_of_a_stop_explains_a_failure() {
  let failure = StreamError::from_message("connection reset");
  let end = |cause: &StreamError, stopping| ending(Some(cause), stopping);
  assert_eq!(ending(None, None), OutboundStreamEnd::Completed);
  assert_eq!(end(&failure, None), OutboundStreamEnd::Failed);
  assert_eq!(end(&failure, Some(OutboundStopError::Idle)), OutboundStreamEnd::StoppedIdle);
  assert_eq!(end(&failure, Some(OutboundStopError::Quarantined)), OutboundStreamEnd::StoppedQuarantined);
  let shutdown = StreamError::from_error(TransportShutdownError);
  assert_eq!(end(&shutdown, Some(OutboundStopError::Idle)), OutboundStreamEnd::TransportShutdown);
  let abrupt = StreamError::from_error(AbruptTerminationError::new("stopped"));
  assert_eq!(end(&abrupt, None), OutboundStreamEnd::Terminated);
}
