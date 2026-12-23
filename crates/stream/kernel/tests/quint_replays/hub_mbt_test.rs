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

//! Real-runtime 1:1 MBT replay for `crates/stream/kernel/specs/hub.qnt`.

use std::{
  io::Error,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Weak},
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::{
    BroadcastHub, BroadcastHubConsumer, HubPeerStatus, HubPoll, MergeHub, MergeHubProducer, PartitionHub,
    PartitionHubConsumer,
  },
};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{action_name, assert_rejects_run_mutants, replay_mbt};

const SPEC: &str = "specs/hub.qnt";

/// The state of the spec that the hubs show. `bLockHeld` and `bInCallback` are left out: the real hub
/// runs a registration and an `Initialize` callback each inside one call.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  mp0: usize,
  mp1: usize,
  m_buf: usize,
  m_delivered: usize,
  m_draining: bool,
  m_stopped: bool,
  m_completed: bool,
  m_at_drain0: bool,
  m_at_drain1: bool,
  bc0: usize,
  bc1: usize,
  bo0: usize,
  bo1: usize,
  b_head: usize,
  b_tail: usize,
  b_upstream_done: bool,
  b_closed: usize,
  pc0: usize,
  pc1: usize,
  pq0: usize,
  pq1: usize,
  p_pend: usize,
  p_dropped: usize,
  p_closed: usize,
  p_outstanding: usize,
}

type Slots<P> = [Option<P>; 2];

// Status codes of hub.qnt: a merge producer or broadcast consumer is 1 while pending,
// a partition consumer is active from registration on.
fn peer_code<P>(peer: Option<&P>, status: impl Fn(&P) -> HubPeerStatus, partition: bool) -> usize {
  match (peer.map(status), partition) {
    | (None, _) => 0,
    | (Some(HubPeerStatus::Pending), _) => 1,
    | (Some(HubPeerStatus::Active), false) => 2,
    | (Some(HubPeerStatus::Active), true) => 1,
    | (Some(HubPeerStatus::Completed | HubPeerStatus::Failed(_)), _) => 3,
    | (Some(HubPeerStatus::Detached), false) => 4,
    | (Some(HubPeerStatus::Detached), true) => 2,
  }
}

fn first_where<P>(slots: &Slots<P>, keep: impl Fn(&P) -> bool) -> Result<&P, String> {
  slots.iter().flatten().find(|peer| keep(peer)).ok_or_else(|| "no peer matches the action".into())
}

fn slot<P>(slots: &Slots<P>, index: usize) -> Result<&P, String> {
  slots[index].as_ref().ok_or_else(|| format!("peer {index} is not attached"))
}

// `s` holds what the harness counts or requested; `observe` overrides every field the hubs expose.
struct Harness {
  merge: MergeHub<u32>,
  producers: Slots<MergeHubProducer<u32>>,
  broadcast: BroadcastHub<u32>,
  b_consumers: Slots<BroadcastHubConsumer<u32>>,
  partition: PartitionHub<Option<usize>>,
  p_consumers: Slots<PartitionHubConsumer<Option<usize>>>,
  s: ModelState,
}

impl Harness {
  fn new() -> Self {
    Self {
      merge: MergeHub::new(3, 2),
      producers: [None, None],
      broadcast: BroadcastHub::new(2),
      b_consumers: [None, None],
      partition: PartitionHub::new(2, |_, target: &Option<usize>| *target),
      p_consumers: [None, None],
      s: ModelState::default(),
    }
  }

  fn observe(&self) -> ModelState {
    let merge_code = |i: usize| peer_code(self.producers[i].as_ref(), MergeHubProducer::status, false);
    let broadcast_code = |i: usize| peer_code(self.b_consumers[i].as_ref(), BroadcastHubConsumer::status, false);
    let partition_code = |i: usize| peer_code(self.p_consumers[i].as_ref(), PartitionHubConsumer::status, true);
    let queued = |i: usize| self.p_consumers[i].as_ref().map_or(0, PartitionHubConsumer::queued);
    let mut out = self.s.clone();
    (out.mp0, out.mp1, out.m_buf, out.m_stopped) =
      (merge_code(0), merge_code(1), self.merge.buffered(), self.merge.is_stopped());
    (out.bc0, out.bc1, out.b_head) = (broadcast_code(0), broadcast_code(1), self.s.b_tail - self.broadcast.buffered());
    out.b_closed = if self.broadcast.is_closed() { self.s.b_closed } else { 0 };
    (out.pc0, out.pc1, out.pq0, out.pq1) = (partition_code(0), partition_code(1), queued(0), queued(1));
    (out.p_outstanding, out.p_pend) = (self.partition.buffered(), self.partition.buffered() - queued(0) - queued(1));
    if self.s.p_closed == 1 && self.partition.is_stopped() {
      out.p_closed = 3;
    }
    out
  }

  fn merge_step(&mut self, action: &str) -> Result<bool, String> {
    let active = |p: &MergeHubProducer<u32>| matches!(p.status(), HubPeerStatus::Active);
    match action {
      | "mergeProducerStart0" | "bugAdmitWhileDraining" => self.producers[0] = Some(self.merge.producer()),
      | "mergeProducerStart1" => self.producers[1] = Some(self.merge.producer()),
      | "mergeProcessRegister" => {
        self.merge.process_registration().then_some(()).ok_or("no queued registration")?;
      },
      | "mergeProducerPush0" | "bugPushWithoutDemand" => {
        slot(&self.producers, 0)?.push(7).unwrap_or_default();
      },
      | "mergeProducerPush1" => slot(&self.producers, 1)?.push(7).unwrap_or_default(),
      | "mergeProducerPushRefused0" => {
        slot(&self.producers, 0)?.push(7).err().ok_or("a producer without demand pushed")?;
      },
      | "mergeConsumerPull"
      | "mergeDrainComplete"
      | "bugDrainCompletesWithBuffered"
      | "bugDemandAfterEveryRead"
      | "bugDemandToOtherProducer" => match self.merge.pull() {
        | HubPoll::Element(_) => self.s.m_delivered += 1,
        | HubPoll::Completed => self.s.m_completed = true,
        | HubPoll::Empty | HubPoll::Failed(_) => {},
      },
      | "mergeProducerFinish" => first_where(&self.producers, active)?.finish(),
      | "mergeStartDraining" => {
        let live = |i: usize| {
          self.producers[i]
            .as_ref()
            .is_some_and(|p| matches!(p.status(), HubPeerStatus::Pending | HubPeerStatus::Active))
        };
        (self.s.m_at_drain0, self.s.m_at_drain1, self.s.m_draining) = (live(0), live(1), true);
        self.merge.drain_and_complete();
      },
      | "mergeConsumerCancel" | "bugStopLeavesQueuedRegister" => self.merge.cancel(),
      | _ => return Ok(false),
    }
    Ok(true)
  }

  fn broadcast_step(&mut self, action: &str) -> Result<bool, String> {
    match action {
      | "broadcastRegister0" => self.b_consumers[0] = Some(self.broadcast.register()),
      | "broadcastRegister1" => self.b_consumers[1] = Some(self.broadcast.register()),
      | "broadcastReleaseLock" | "broadcastExitCallback" => {},
      | "broadcastInitialize" | "bugInitializeUnderLock" => {
        let (hub, consumers, s) = (&self.broadcast, &self.b_consumers, &mut self.s);
        hub.process_registrations(|id, offset| {
          // Re-entering the hub here would never return if the callback ran under its lock.
          assert!(hub.buffered() <= 2);
          let registered_as = |i: usize| consumers[i].as_ref().is_some_and(|c| c.id() == id);
          *if registered_as(0) { &mut s.bo0 } else { &mut s.bo1 } = offset;
        });
      },
      | "broadcastPublish" | "bugPublishBeyondBuffer" => {
        self.s.b_tail += usize::from(self.broadcast.offer(9).is_ok());
      },
      | "broadcastConsume0" | "bugHeadPassesSlowConsumer" => self.broadcast_poll(0)?,
      | "broadcastConsume1" => self.broadcast_poll(1)?,
      | "broadcastConsumerCancel0" => slot(&self.b_consumers, 0)?.cancel(),
      | "broadcastConsumerCancel1" => slot(&self.b_consumers, 1)?.cancel(),
      | "broadcastUpstreamFinish" => {
        self.broadcast.complete();
        self.s.b_upstream_done = true;
      },
      | "broadcastConsumerReachesEnd" => {
        let active0 = self.b_consumers[0].as_ref().is_some_and(|c| matches!(c.status(), HubPeerStatus::Active));
        self.broadcast_poll(usize::from(!(active0 && self.s.bo0 == self.s.b_tail)))?;
      },
      | "broadcastUpstreamFail" => {
        self.broadcast.fail(StreamError::from_message("upstream failed"));
        self.s.b_closed = 2;
      },
      | "broadcastHubStop" | "bugCloseSkipsPendingRegistration" => {
        self.broadcast.stop();
        self.s.b_closed = self.s.b_closed.max(1);
      },
      | _ => return Ok(false),
    }
    Ok(true)
  }

  fn broadcast_poll(&mut self, index: usize) -> Result<(), String> {
    if let HubPoll::Element(_) = slot(&self.b_consumers, index)?.poll() {
      *if index == 0 { &mut self.s.bo0 } else { &mut self.s.bo1 } += 1;
    }
    Ok(())
  }

  // The hub drops silently, like Pekko: an accepted offer that leaves the buffer unchanged.
  fn partition_offer(&mut self, target: Option<usize>) {
    let before = self.partition.buffered();
    if self.partition.offer(target).is_ok() && self.partition.buffered() == before {
      self.s.p_dropped += 1;
    }
  }

  fn partition_target(&self, index: usize) -> Result<Option<usize>, String> {
    Ok(Some(slot(&self.p_consumers, index)?.id()))
  }

  fn partition_step(&mut self, action: &str) -> Result<bool, String> {
    match action {
      | "partitionRegister0" => self.p_consumers[0] = Some(self.partition.register()),
      | "partitionRegister1" => self.p_consumers[1] = Some(self.partition.register()),
      | "partitionPublishPending" | "partitionPublishDrop" => self.partition_offer(None),
      | "partitionPublishTo0" | "bugPartitionIgnoresBackpressure" | "bugRouteToUnregistered" => {
        self.partition_offer(self.partition_target(0)?);
      },
      | "partitionPublishTo1" => self.partition_offer(self.partition_target(1)?),
      | "partitionConsume" => {
        drop(first_where(&self.p_consumers, |c| c.queued() > 0)?.poll());
      },
      | "partitionConsumerCompletes" => {
        let consumer =
          first_where(&self.p_consumers, |c| matches!(c.status(), HubPeerStatus::Active) && c.queued() == 0)?;
        drop(consumer.poll());
      },
      | "partitionUnregister0" => slot(&self.p_consumers, 0)?.cancel(),
      | "partitionUnregister1" => slot(&self.p_consumers, 1)?.cancel(),
      | "partitionUpstreamFinish" | "bugPartitionFinishDropsBuffered" => {
        self.partition.complete();
        self.s.p_closed = 1;
      },
      | "partitionUpstreamFail" | "bugPartitionCloseSkipsConsumer" => {
        self.partition.fail(StreamError::from_message("upstream failed"));
        self.s.p_closed = 2;
      },
      | _ => return Ok(false),
    }
    Ok(true)
  }

  // Each bug action replays the real operation it imitates; an action no hub handles fails.
  fn apply(&mut self, action: &str) -> Result<(), String> {
    let handled = matches!(action, "init" | "idle")
      || self.merge_step(action)?
      || self.broadcast_step(action)?
      || self.partition_step(action)?;
    if handled {
      Ok(())
    } else {
      Err(format!("unsupported action: {action}"))
    }
  }
}

impl Driver for Harness {
  type State = ModelState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    self.apply(&action_name(step)).map_err(|reason| Error::other(reason).into())
  }
}

impl State<Harness> for ModelState {
  fn from_driver(harness: &Harness) -> QuintResult<Self> {
    Ok(harness.observe())
  }
}

#[test]
fn hubs_refuse_an_invalid_buffer_size() {
  assert!(catch_unwind(|| MergeHub::<u32>::new(0, 0)).is_err());
  assert!(catch_unwind(|| BroadcastHub::<u32>::new(3)).is_err());
  assert!(catch_unwind(|| PartitionHub::<u32>::new(0, |_, _| None)).is_err());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn hub_replays_the_runs() {
  let runs: [(&str, usize); 14] = [
    ("mergeHappyPathTest", 8),
    ("mergeRespectsProducerBufferTest", 18),
    ("mergeProducersHaveOwnBuffersTest", 16),
    ("mergeAdmissionAndDrainingTest", 11),
    ("mergeConsumerCancelTest", 6),
    ("broadcastSlowestControlsRateTest", 15),
    ("broadcastCompletionTest", 11),
    ("broadcastFailureNotifiesPendingTest", 8),
    ("broadcastUnregisterDuringRegistrationTest", 11),
    ("partitionRoutingTest", 7),
    ("partitionUnregisterTest", 8),
    ("partitionCloseNotifiesConsumersTest", 5),
    ("partitionUpstreamFinishTest", 7),
    ("partitionUpstreamFinishWithoutConsumersTest", 2),
  ];
  replay_mbt(SPEC, &runs, Harness::new);
}

/// Each run of the spec takes a bug action. The real hub keeps the rule, so it leaves the run at that
/// action or at a later one.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn hub_rejects_each_broken_hub() {
  let defects: [(&str, &str); 14] = [
    ("bugPushWithoutDemandTest", "step 6 bugPushWithoutDemand.mBuf: expected 4, got 3"),
    ("bugDemandAfterEveryReadTest", "step 7 mergeProducerPush0.mBuf: expected 3, got 2"),
    ("bugDemandToOtherProducerTest", "step 13 mergeProducerPush1.mBuf: expected 5, got 4"),
    ("bugAdmitWhileDrainingTest", "step 2 bugAdmitWhileDraining.mp0: expected 1, got 3"),
    ("bugAdmitAfterProducerSwapWhileDrainingTest", "step 5 bugAdmitWhileDraining.mp0: expected 1, got 3"),
    ("bugStopLeavesQueuedRegisterTest", "step 2 bugStopLeavesQueuedRegister.mp0: expected 1, got 3"),
    ("bugDrainCompletesWithBufferedTest", "step 5 bugDrainCompletesWithBuffered.mBuf: expected 1, got 0"),
    ("bugPublishBeyondBufferTest", "step 3 bugPublishBeyondBuffer.bTail: expected 3, got 2"),
    ("bugHeadPassesSlowConsumerTest", "step 10 bugHeadPassesSlowConsumer.bHead: expected 1, got 0"),
    ("bugCloseSkipsPendingRegistrationTest", "step 3 bugCloseSkipsPendingRegistration.bc0: expected 1, got 3"),
    ("bugPartitionIgnoresBackpressureTest", "step 4 bugPartitionIgnoresBackpressure.pq0: expected 3, got 2"),
    ("bugRouteToUnregisteredTest", "step 3 bugRouteToUnregistered.pOutstanding: expected 0, got 1"),
    ("bugPartitionCloseSkipsConsumerTest", "step 2 bugPartitionCloseSkipsConsumer.pc0: expected 1, got 3"),
    ("bugPartitionFinishDropsBufferedTest", "step 3 bugPartitionFinishDropsBuffered.pq0: expected 0, got 1"),
  ];
  assert_rejects_run_mutants(SPEC, &defects, Harness::new);
}

#[test]
fn partition_offer_reserves_its_slot_while_the_partitioner_runs() {
  let hub = Arc::new_cyclic(|this: &Weak<PartitionHub<u32>>| {
    let this = Weak::clone(this);
    PartitionHub::new(1, move |ids: &[usize], element: &u32| {
      assert!(*element != 2, "partitioner fails");
      assert!(*element != 1 || this.upgrade().expect("hub").offer(3) == Err(3), "reentrant offer passed a full buffer");
      ids.first().copied()
    })
  });
  let _consumer = hub.register();
  assert!(catch_unwind(AssertUnwindSafe(|| hub.offer(2))).is_err());
  assert_eq!((hub.offer(1), hub.buffered()), (Ok(()), 1));
}
