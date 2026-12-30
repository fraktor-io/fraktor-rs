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

//! Artery stages on an interpreter (OutboundHandshakeSpec and InboundHandshakeSpec).

extern crate fraktor_remote_testkit;

mod support {
  mod test_host;
  mod test_node;
  mod test_time;
  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

mod artery_handshake_stages {
  mod streams;

  pub(super) use streams::{lane_with, local, outbound, remote, Probe, Streams, UNIT};
}

use artery_handshake_stages::{lane_with, local, outbound, remote, Probe, Streams, UNIT};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_remote_kernel::kernel::{
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::{AssociationState, HandshakeSettings},
  serialization::artery::{ActorSystemTerminating, Flush, Quarantined},
};
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};
use std::{
  sync::Arc,
  thread,
  time::{Duration, Instant},
};
use support::{TestNode, TestTime};

fn fresh() -> Streams {
  Streams::new(AssociationState::new())
}
fn known() -> Streams {
  Streams::new(AssociationState::with_peer(remote().uid()))
}
fn hint() -> Message {
  Message::new(ActorSystemTerminating::new(remote()))
}

#[test]
fn first_pull_always_sends_a_request_and_only_a_known_peer_pulls_data() {
  let mut lane = known();
  lane.start();
  let seen = lane.probe.seen();
  assert_eq!((seen.requests, seen.pulled), (1, true));
  lane.data(42);
  assert_eq!(lane.probe.seen().data, [42]);
}

#[test]
fn retry_precedes_timeout_without_pulling_upstream() {
  let mut lane = fresh();
  lane.start();
  lane.tick(1);
  lane.tick(1);
  let seen = lane.probe.seen();
  assert_eq!((seen.requests, seen.pulled), (3, false));
  lane.tick(3);
  assert_eq!(lane.probe.seen().error.as_deref(), Some("Artery handshake timed out"));
  assert_eq!(lane.timers.queued(), 0);
  assert!(!lane.timers.has_handler(1));
}

/// The scheduler refuses the liveness probe in `preStart` and the retry in `onPull` (`Handshake.scala:98-104,153`).
#[test]
fn an_interval_of_zero_fails_the_lane() {
  let settings = |retry_interval, liveness_probe_interval| HandshakeSettings {
    timeout: UNIT * 5,
    retry_interval,
    inject_interval: UNIT * 2,
    liveness_probe_interval,
  };
  for settings in [settings(UNIT, Some(Duration::ZERO)), settings(Duration::ZERO, None)] {
    let (clock, probe) = (SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))), Probe::default());
    let timers = StageTimerRegistry::new(clock.clone());
    let mut lane = lane_with(&probe, probe.peer(AssociationState::new(), clock), &timers, settings);
    lane.init();
    lane.execute(100);
    let seen = probe.seen();
    assert_eq!((seen.requests, seen.error.as_deref()), (0, Some("Fixed delay must be positive")), "{settings:?}");
    assert_eq!(timers.queued(), 0);
    assert!(!timers.has_handler(1));
  }
}

#[test]
fn only_control_response_releases_waiting_lane_and_injection_preserves_order() {
  let mut lane = fresh();
  lane.start();
  lane.send(Message::new(HandshakeRsp::new(remote())), false, false);
  assert!(!lane.probe.seen().pulled);
  lane.send(Message::new(HandshakeRsp::new(remote())), true, false);
  assert!(lane.probe.seen().pulled);
  lane.data(1);
  lane.tick(2);
  assert_eq!(lane.probe.seen().requests, 1);
  lane.data(2);
  lane.data(3);
  assert_eq!(lane.probe.seen().requests, 2);
  assert_eq!(lane.probe.seen().data, [1, 2, 3]);
}

#[test]
fn unanswered_probes_do_not_count_as_peer_activity() {
  let mut lane = known();
  lane.start();
  lane.tick(3);
  lane.tick(3);
  assert_eq!(lane.probe.seen().requests, 3);
  assert!(lane.probe.seen().error.is_none());
}

#[test]
fn request_must_target_local_and_registration_reaches_both_lanes() {
  let mut lane = fresh();
  lane.send(Message::new(HandshakeReq::new(remote(), remote().address().clone())), false, false);
  lane.send(Message::new(1), true, false);
  assert_eq!(lane.probe.seen().unknown, 1);
  assert_eq!(lane.probe.seen().responses, 0);
  lane.send(Message::new(HandshakeReq::new(remote(), local().address().clone())), false, false);
  lane.send(Message::new(2), true, false);
  lane.send(Message::new(3), false, false);
  assert_eq!(lane.probe.seen().responses, 1);
  assert_eq!(lane.probe.seen().inbound, 2);
}

#[test]
fn quarantine_does_not_answer_a_notice_or_an_actor_selection_heartbeat() {
  let mut lane = known();
  lane.peer.quarantine(&remote(), false);
  lane.send(Message::new(Quarantined::new(remote(), local())), true, false);
  lane.send(Message::new("selection heartbeat"), false, false);
  assert_eq!(lane.probe.seen().notices, 0);
  lane.send(Message::new(42), false, false);
  assert_eq!(lane.probe.seen().notices, 1);
  assert_eq!(lane.probe.seen().inbound, 0);
}

#[test]
fn flush_replies_before_admission_and_missing_senders_are_reported() {
  let mut lane = fresh();
  lane.send(Message::new(Flush), false, true);
  lane.send(Message::new(Flush), true, false);
  lane.send(hint(), true, false);
  let seen = lane.probe.seen();
  assert_eq!(seen.flush, [3]);
  assert_eq!((seen.missing, seen.hints, seen.inbound), (2, 0, 0));
  assert_eq!(lane.control_timers.queued(), 0);
}

#[test]
fn shutdown_replies_on_every_lane_and_only_control_retires_the_peer() {
  let mut lane = known();
  lane.send(hint(), false, true);
  lane.send(hint(), true, true);
  assert_eq!(lane.probe.seen().hints, 2);
  assert_eq!(lane.ordinary_timers.queued(), 0);
  assert_eq!(lane.control_timers.queued(), 1);
  assert_eq!(lane.probe.seen().harmless, 0);
  lane.tick(1);
  assert_eq!(lane.probe.seen().harmless, 1);
  lane.send(Message::new(1), false, false);
  assert_eq!(lane.probe.seen().notices, 0);
  assert_eq!(lane.probe.seen().inbound, 0);
}

#[test]
fn a_control_hint_outlives_the_inbound_connection() {
  let mut lane = known();
  lane.send(hint(), true, true);
  lane.end_control();
  assert_eq!(lane.control_timers.queued(), 1);
  lane.tick(1);
  assert_eq!(lane.probe.seen().harmless, 1);
  assert!(!lane.control_timers.has_handler(2));
}

#[test]
fn shutdown_or_reincarnation_prevents_a_stale_quarantine() {
  for shutdown in [false, true] {
    let mut lane = known();
    lane.send(hint(), true, true);
    if shutdown {
      lane.probe.0.lock().unwrap().shutdown = true;
    } else {
      lane.send(Message::new(HandshakeRsp::new(UniqueAddress::new(remote().address().clone(), 3))), true, false);
    }
    lane.tick(1);
    assert_eq!(lane.probe.seen().harmless, 0);
  }
}

#[test]
fn actor_interpreter_retries_and_fails_on_its_own_threads() {
  let node = TestNode::threaded("handshakeTimers");
  let supervisor = StreamSupervisor::start(&node.system).unwrap();
  let clock = supervisor.clock().unwrap();
  let timers = StageTimerRegistry::new(clock.clone());
  let probe = Probe::default();
  let peer = probe.peer(AssociationState::new(), clock);
  let graph = outbound(&probe, peer, &timers, TestTime::dilated(Duration::from_millis(100)));
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_interpreter(graph, Some(timers)).unwrap();
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(10));
  while probe.seen().error.is_none() && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  let seen = probe.seen();
  materializer.shutdown();
  node.system.terminate();
  assert_eq!(seen.error.as_deref(), Some("Artery handshake timed out"));
  assert!(seen.requests >= 2);
  assert!(!seen.pulled);
}

#[test]
fn a_delayed_handshake_takes_the_association_back() {
  for quarantine in [None, Some(false), Some(true)] {
    for request in [false, true] {
      let mut lane = fresh();
      let first = remote();
      let live = UniqueAddress::new(remote().address().clone(), 0);
      lane.send_from(first.uid(), Message::new(HandshakeRsp::new(first.clone())), true, false);
      if let Some(harmless) = quarantine {
        lane.peer.quarantine(&first, harmless);
      }
      // A fresh incarnation may have a numerically smaller identifier.
      lane.send_from(
        live.uid(),
        Message::new(HandshakeReq::new(live.clone(), local().address().clone())),
        false,
        false,
      );
      lane.start();
      let late = if request {
        Message::new(HandshakeReq::new(first.clone(), local().address().clone()))
      } else {
        Message::new(HandshakeRsp::new(first.clone()))
      };
      lane.tick(2);
      lane.send_from(first.uid(), late, !request, false);
      lane.send_from(live.uid(), Message::new(42), false, false);
      let seen = lane.probe.seen();
      assert_eq!((seen.inbound, seen.unknown), (1, 0), "quarantine={quarantine:?}, request={request}");
      assert_eq!(seen.responses, 1 + usize::from(request));
      lane.tick(1);
      // The new incarnation starts a new timestamp (ArteryTransport.scala:203-209), so no probe is due.
      assert_eq!(lane.probe.seen().requests, 1, "request={request}");
      // Only the current incarnation can be quarantined (Association.scala:554-600). The displaced one stays
      // registered and is delivered. One that was quarantined before stays so.
      lane.peer.quarantine(&live, false);
      lane.peer.quarantine(&first, false);
      lane.send_from(live.uid(), Message::new(43), false, false);
      lane.send_from(first.uid(), Message::new(44), false, false);
      let seen = lane.probe.seen();
      assert_eq!(seen.inbound, 2, "quarantine={quarantine:?}, request={request}");
      assert_eq!(seen.notices, usize::from(quarantine != Some(true)), "quarantine={quarantine:?}, request={request}");
    }
  }
}

#[test]
fn a_quarantine_inherited_from_the_association_outlives_a_new_registration() {
  let mut state = AssociationState::with_peer(remote().uid());
  state.retire_peer();
  state.register(0);
  let mut lane = Streams::new(state);
  let inherited = UniqueAddress::new(remote().address().clone(), 0);
  lane.send(Message::new(HandshakeRsp::new(remote())), true, false);
  lane.send_from(0, Message::new(42), false, false);
  lane.send(Message::new(43), false, false);
  assert_eq!((lane.probe.seen().inbound, lane.probe.seen().notices), (1, 1));
  lane.peer.quarantine(&inherited, false);
  lane.send_from(0, Message::new(44), false, false);
  assert_eq!(lane.probe.seen().inbound, 2, "the inherited peer is no longer the current one");
}

#[test]
fn the_first_completion_releases_a_waiting_lane_whatever_follows_it() {
  let mut lane = fresh();
  lane.start();
  let live = UniqueAddress::new(remote().address().clone(), 3);
  lane.receive(remote().uid(), Message::new(HandshakeRsp::new(remote())), true, false);
  lane.receive(live.uid(), Message::new(HandshakeRsp::new(live)), true, false);
  lane.receive(remote().uid(), Message::new(42), false, false);
  assert_eq!(lane.probe.seen().inbound, 1, "admission of the replaced peer is a separate matter");
  lane.out.run_async_inputs(1, 100);
  lane.out.execute(100);
  // The callback does not look at the UID (Handshake.scala:82-88).
  assert!(lane.probe.seen().pulled, "the first completion releases the lane");
}

#[test]
fn a_quarantine_before_the_completion_callback_does_not_hold_the_lane_back() {
  let mut lane = fresh();
  lane.start();
  lane.receive(remote().uid(), Message::new(HandshakeRsp::new(remote())), true, false);
  lane.peer.quarantine(&remote(), false);
  lane.out.run_async_inputs(100, 100);
  lane.out.execute(100);
  assert!(lane.probe.seen().pulled);
}

#[test]
fn an_injected_handshake_on_the_ordinary_lane_defers_the_control_probe() {
  let mut lane = known();
  lane.start();
  lane.start_ordinary();
  lane.tick(2);
  lane.ordinary_data(1);
  let ordinary = lane.ordinary_probe.seen();
  assert_eq!((ordinary.requests, ordinary.data), (2, vec![1]), "the second request was injected");
  lane.tick(1);
  assert_eq!(lane.probe.seen().requests, 1, "the association was used one second ago");
  lane.tick(3);
  assert_eq!(lane.probe.seen().requests, 2, "the association has been idle for four seconds");
  assert_eq!(lane.ordinary_probe.seen().requests, 2, "only the control lane probes");
}

#[test]
fn a_control_response_counts_as_use_before_the_lane_hears_of_it() {
  let mut lane = known();
  lane.start();
  lane.tick(2);
  lane.receive(remote().uid(), Message::new(HandshakeRsp::new(remote())), true, false);
  lane.tick(1);
  assert_eq!(lane.probe.seen().requests, 1);
}

#[test]
fn a_late_completion_callback_is_no_use_of_the_association() {
  let mut lane = known();
  lane.start();
  lane.receive(remote().uid(), Message::new(HandshakeRsp::new(remote())), true, false);
  lane.tick(2);
  lane.out.run_async_inputs(100, 100);
  lane.out.execute(100);
  lane.tick(1);
  assert_eq!(lane.probe.seen().requests, 2);
}

#[test]
fn starting_a_lane_without_demand_is_no_use_of_the_association() {
  let mut lane = known();
  lane.start();
  lane.tick(2);
  lane.ordinary_out.init();
  assert_eq!(lane.ordinary_probe.seen().requests, 0);
  lane.tick(1);
  assert_eq!(lane.probe.seen().requests, 2);
}

#[test]
fn a_new_incarnation_or_a_quarantine_renews_the_shared_timestamp() {
  for quarantine in [false, true] {
    let mut lane = known();
    lane.start();
    lane.tick(2);
    if quarantine {
      lane.peer.quarantine(&remote(), false);
    } else {
      let live = UniqueAddress::new(remote().address().clone(), 3);
      lane.receive(live.uid(), Message::new(HandshakeReq::new(live, local().address().clone())), false, false);
    }
    lane.tick(1);
    assert_eq!(lane.probe.seen().requests, 1, "quarantine={quarantine}");
  }
}

#[test]
fn a_replaced_incarnation_stays_admitted_unless_it_was_quarantined() {
  for quarantine in [None, Some(false), Some(true)] {
    let mut lane = fresh();
    let first = remote();
    let live = UniqueAddress::new(remote().address().clone(), 3);
    lane.send(Message::new(HandshakeRsp::new(first.clone())), true, false);
    if let Some(harmless) = quarantine {
      lane.peer.quarantine(&first, harmless);
    }
    lane.send_from(live.uid(), Message::new(HandshakeReq::new(live.clone(), local().address().clone())), false, false);
    for control in [false, true] {
      lane.send_from(first.uid(), Message::new(1), control, false);
    }
    let seen = lane.probe.seen();
    let (inbound, notices) = match quarantine {
      | None => (2, 0),
      | Some(false) => (0, 2),
      | Some(true) => (0, 0),
    };
    assert_eq!((seen.inbound, seen.notices, seen.unknown), (inbound, notices, 0), "quarantine={quarantine:?}");
    lane.send_from(live.uid(), Message::new(2), false, false);
    lane.send_from(4, Message::new(3), false, false);
    let seen = lane.probe.seen();
    assert_eq!((seen.inbound, seen.unknown), (inbound + 1, 1), "an origin without a handshake stays unknown");
  }
}
