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
  panic::catch_unwind,
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::{
    BroadcastHub, BroadcastHubConsumer, HubPeerStatus, HubPoll, MergeHub, MergeHubProducer, PartitionHub,
    PartitionHubConsumer, PartitionHubSource,
  },
};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize};

use crate::mbt_support_test::{action_name, assert_rejects_run_mutants, replay_mbt};

const SPEC: &str = "specs/hub.qnt";

/// The state of the spec that the hubs show. `bLockHeld` and `bInCallback` are left out: the real
/// hub runs a registration and an `Initialize` callback each inside one call.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  #[serde(deserialize_with = "detached_when_vanished")]
  mp0: usize,
  mp1: usize,
  m_buf: usize,
  m_delivered: usize,
  m_draining: bool,
  m_stopped: bool,
  m_completed: bool,
  m_at_drain0: bool,
  m_at_drain1: bool,
  #[serde(deserialize_with = "detached_when_vanished")]
  bc0: usize,
  bc1: usize,
  bo0: usize,
  bo1: usize,
  b_head: usize,
  b_tail: usize,
  b_upstream_done: bool,
  b_closed: usize,
  #[serde(deserialize_with = "detached_when_vanished")]
  pc0: usize,
  pc1: usize,
  pq0: usize,
  pq1: usize,
  p_pend: usize,
  p_dropped: usize,
  p_closed: usize,
  p_outstanding: usize,
}

/// The status of a dropped handle cannot be read, so the replay takes it as detached (4). The spec
/// writes 6 when the hub still counts on such a peer, and only the rest of the state may tell.
fn detached_when_vanished<'de, D: Deserializer<'de>>(deserializer: D) -> Result<usize, D::Error> {
  usize::deserialize(deserializer).map(|code| if code == 6 { 4 } else { code })
}

type Slots<P> = [Option<P>; 2];

// Status codes of hub.qnt. A PartitionHub tells a consumer that failed (5) from one that completed.
fn peer_code<P>(peer: Option<&P>, status: impl Fn(&P) -> HubPeerStatus, partition: bool) -> usize {
  match peer.map(status) {
    | None => 0,
    | Some(HubPeerStatus::Pending) => 1,
    | Some(HubPeerStatus::Active) => 2,
    | Some(HubPeerStatus::Failed(_)) if partition => 5,
    | Some(HubPeerStatus::Completed | HubPeerStatus::Failed(_)) => 3,
    | Some(HubPeerStatus::Detached) => 4,
  }
}

/// Where the partitioner sends an element of the spec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
  /// The consumer that the spec calls 0 or 1.
  Consumer(usize),
  Drop,
  Unknown,
}

/// Ids of the consumers that the spec calls 0 and 1, once they have registered.
type ConsumerIds = Arc<Mutex<[Option<usize>; 2]>>;

fn partition_hub(start_after: usize, ids: &ConsumerIds) -> PartitionHub<Target> {
  let ids = Arc::clone(ids);
  PartitionHub::new(start_after, 2, move |_, target: &Target| match *target {
    | Target::Consumer(slot) => Some(ids.lock().expect("ids")[slot].unwrap_or(usize::MAX)),
    | Target::Drop => None,
    | Target::Unknown => Some(usize::MAX),
  })
}

fn first_where<P>(slots: &Slots<P>, keep: impl Fn(&P) -> bool) -> Result<&P, String> {
  slots.iter().flatten().find(|peer| keep(peer)).ok_or_else(|| "no peer matches the action".into())
}

fn running<H>(hub: Option<H>) -> Result<H, String> {
  hub.ok_or_else(|| "the hub is gone".into())
}

/// Drops the handle of a hub or a peer without any call that says so.
fn vanish<H>(handle: &mut Option<H>) -> Result<(), String> {
  handle.take().map(drop).ok_or_else(|| "the handle is already gone".into())
}

fn slot<P>(slots: &Slots<P>, index: usize) -> Result<&P, String> {
  slots[index].as_ref().ok_or_else(|| format!("peer {index} is not attached"))
}

// `s` holds what the harness counts or requested; `observe` overrides every field the hubs expose.
struct Harness {
  merge: Option<MergeHub<u32>>,
  producers: Slots<MergeHubProducer<u32>>,
  broadcast: Option<BroadcastHub<u32>>,
  b_consumers: Slots<BroadcastHubConsumer<u32>>,
  partition: Option<PartitionHub<Target>>,
  p_source: PartitionHubSource<Target>,
  p_consumers: Slots<PartitionHubConsumer<Target>>,
  p_ids: ConsumerIds,
  // Whether producer 0, broadcast consumer 0 and partition consumer 0 dropped their handle.
  vanished: [bool; 3],
  s: ModelState,
}

impl Harness {
  fn new() -> Self {
    let p_ids = ConsumerIds::default();
    let partition = partition_hub(0, &p_ids);
    Self {
      merge: Some(MergeHub::new(3, 2)),
      producers: [None, None],
      broadcast: Some(BroadcastHub::new(2)),
      b_consumers: [None, None],
      p_source: partition.source(),
      partition: Some(partition),
      p_consumers: [None, None],
      p_ids,
      vanished: [false; 3],
      s: ModelState::default(),
    }
  }

  fn observe(&self) -> ModelState {
    let merge_code = |i: usize| peer_code(self.producers[i].as_ref(), MergeHubProducer::status, false);
    let broadcast_code = |i: usize| peer_code(self.b_consumers[i].as_ref(), BroadcastHubConsumer::status, false);
    let partition_code = |i: usize| peer_code(self.p_consumers[i].as_ref(), PartitionHubConsumer::status, true);
    let queued = |i: usize| self.p_consumers[i].as_ref().map_or(0, PartitionHubConsumer::queued);
    let mut out = self.s.clone();
    // A hub that is gone holds nothing and has stopped.
    (out.m_buf, out.m_stopped) = self.merge.as_ref().map_or((0, true), |hub| (hub.buffered(), hub.is_stopped()));
    (out.mp0, out.mp1) = (merge_code(0), merge_code(1));
    (out.bc0, out.bc1) = (broadcast_code(0), broadcast_code(1));
    out.b_head = self.s.b_tail - self.broadcast.as_ref().map_or(0, BroadcastHub::buffered);
    let closed = self.broadcast.as_ref().is_none_or(BroadcastHub::is_closed);
    out.b_closed = if closed { self.s.b_closed } else { 0 };
    (out.pc0, out.pc1, out.pq0, out.pq1) = (partition_code(0), partition_code(1), queued(0), queued(1));
    out.p_outstanding = self.partition.as_ref().map_or(0, PartitionHub::buffered);
    out.p_pend = out.p_outstanding - queued(0) - queued(1);
    if self.partition.as_ref().is_none_or(PartitionHub::is_stopped) {
      out.p_closed = match self.partition.as_ref().and_then(PartitionHub::failure) {
        | None => 3,
        | Some(error) if error.to_string().contains("upstream failed") => 2,
        | Some(_) => 4,
      };
    }
    let codes = [&mut out.mp0, &mut out.bc0, &mut out.pc0];
    codes.into_iter().zip(self.vanished).filter(|(_, vanished)| *vanished).for_each(|(code, _)| *code = 4);
    out
  }

  fn merge_step(&mut self, action: &str) -> Result<bool, String> {
    let active = |p: &MergeHubProducer<u32>| matches!(p.status(), HubPeerStatus::Active);
    match action {
      | "mergeProducerStart0" | "bugAdmitWhileDraining" => {
        self.producers[0] = Some(running(self.merge.as_ref())?.producer())
      },
      | "mergeProducerStart1" => self.producers[1] = Some(running(self.merge.as_ref())?.producer()),
      | "mergeProcessRegister" => {
        running(self.merge.as_ref())?.process_registration().then_some(()).ok_or("no queued registration")?;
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
      | "mergeConsumerWaits"
      | "bugDrainCompletesWithBuffered"
      | "bugDemandAfterEveryRead"
      | "bugDemandToOtherProducer" => match running(self.merge.as_ref())?.pull() {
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
        running(self.merge.as_ref())?.drain_and_complete();
      },
      | "mergeConsumerCancel" | "bugStopLeavesQueuedRegister" => running(self.merge.as_ref())?.cancel(),
      | "mergeProducerVanish0" | "bugVanishedProducerStaysLive" => {
        vanish(&mut self.producers[0])?;
        self.vanished[0] = true;
      },
      | "mergeHubVanish" | "bugVanishedMergeHubLeavesProducer" => vanish(&mut self.merge)?,
      | _ => return Ok(false),
    }
    Ok(true)
  }

  fn broadcast_step(&mut self, action: &str) -> Result<bool, String> {
    match action {
      | "broadcastRegister0" => self.b_consumers[0] = Some(running(self.broadcast.as_ref())?.register()),
      | "broadcastRegister1" => self.b_consumers[1] = Some(running(self.broadcast.as_ref())?.register()),
      | "broadcastReleaseLock" | "broadcastExitCallback" => {},
      | "broadcastInitialize" | "bugInitializeUnderLock" => {
        let (hub, consumers, s) = (running(self.broadcast.as_ref())?, &self.b_consumers, &mut self.s);
        hub.process_registrations(|id, offset| {
          // Re-entering the hub here would never return if the callback ran under its lock.
          assert!(hub.buffered() <= 2);
          let registered_as = |i: usize| consumers[i].as_ref().is_some_and(|c| c.id() == id);
          *if registered_as(0) { &mut s.bo0 } else { &mut s.bo1 } = offset;
        });
      },
      | "broadcastPublish" | "bugPublishBeyondBuffer" => {
        self.s.b_tail += usize::from(running(self.broadcast.as_ref())?.offer(9).is_ok());
      },
      | "broadcastConsume0" | "bugHeadPassesSlowConsumer" => self.broadcast_poll(0)?,
      | "broadcastConsume1" => self.broadcast_poll(1)?,
      | "broadcastConsumerCancel0" => slot(&self.b_consumers, 0)?.cancel(),
      | "broadcastConsumerCancel1" => slot(&self.b_consumers, 1)?.cancel(),
      | "broadcastUpstreamFinish" => {
        running(self.broadcast.as_ref())?.complete();
        self.s.b_upstream_done = true;
      },
      | "broadcastConsumerReachesEnd" => {
        let active0 = self.b_consumers[0].as_ref().is_some_and(|c| matches!(c.status(), HubPeerStatus::Active));
        self.broadcast_poll(usize::from(!(active0 && self.s.bo0 == self.s.b_tail)))?;
      },
      | "broadcastUpstreamFail" => {
        running(self.broadcast.as_ref())?.fail(StreamError::from_message("upstream failed"));
        self.s.b_closed = 2;
      },
      | "broadcastHubStop" | "bugCloseSkipsPendingRegistration" => {
        running(self.broadcast.as_ref())?.stop();
        self.s.b_closed = self.s.b_closed.max(1);
      },
      | "broadcastConsumerVanish0" | "bugVanishedConsumerHoldsBroadcastHead" => {
        vanish(&mut self.b_consumers[0])?;
        self.vanished[1] = true;
      },
      | "broadcastHubVanish" | "bugVanishedBroadcastHubLeavesConsumer" => {
        vanish(&mut self.broadcast)?;
        self.s.b_closed = 1;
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

  // The hub drops silently, like Pekko: elements leave the buffer of a running hub without a
  // consumer.
  fn count_dropped(&mut self, buffered: usize) {
    if let Some(hub) = self.partition.as_ref().filter(|hub| !hub.is_stopped()) {
      self.s.p_dropped += buffered - hub.buffered();
    }
  }

  fn partition_offer(&mut self, target: Target) -> Result<(), String> {
    let hub = running(self.partition.as_mut())?;
    let before = hub.buffered();
    if hub.offer(target).is_ok() {
      self.count_dropped(before + 1);
    }
    Ok(())
  }

  fn partition_register(&mut self, slot: usize) {
    let consumer = self.p_source.register();
    self.p_ids.lock().expect("ids")[slot] = Some(consumer.id());
    self.p_consumers[slot] = Some(consumer);
  }

  fn partition_step(&mut self, action: &str) -> Result<bool, String> {
    match action {
      | "initStartingAfterTwo" => {
        let partition = partition_hub(2, &self.p_ids);
        self.p_source = partition.source();
        self.partition = Some(partition);
      },
      | "partitionRegister0" => self.partition_register(0),
      | "partitionRegister1" => self.partition_register(1),
      | "partitionProcessRegistrations" | "bugWaitingSkipsPartitioner" | "bugLeaverIsNotCounted" => {
        let hub = running(self.partition.as_mut())?;
        let before = hub.buffered();
        hub.process_registrations();
        self.count_dropped(before);
      },
      | "partitionPublishWaitingForDrop" | "partitionPublishDrop" | "partitionOfferRefused" => {
        self.partition_offer(Target::Drop)?;
      },
      | "partitionPublishWaitingFor0"
      | "partitionPublishTo0"
      | "bugPartitionIgnoresBackpressure"
      | "bugRouteToUnregistered"
      | "bugStartsTooEarly" => self.partition_offer(Target::Consumer(0))?,
      | "partitionPublishWaitingFor1" | "partitionPublishTo1" => self.partition_offer(Target::Consumer(1))?,
      | "partitionPublishUnknown" | "bugUnknownConsumerDrops" => self.partition_offer(Target::Unknown)?,
      | "partitionConsume" => {
        let consumer = first_where(&self.p_consumers, |c| c.queued() > 0)?;
        let owner = self.p_consumers.iter().position(|c| c.as_ref().is_some_and(|c| c.id() == consumer.id()));
        let polled = consumer.poll();
        if !matches!(polled, HubPoll::Element(Target::Consumer(slot)) if Some(slot) == owner) {
          return Err(format!("consumer {owner:?} got {polled:?}"));
        }
      },
      | "partitionConsumerCompletes" => {
        let consumer =
          first_where(&self.p_consumers, |c| matches!(c.status(), HubPeerStatus::Active) && c.queued() == 0)?;
        drop(consumer.poll());
      },
      | "partitionUnregister0" => slot(&self.p_consumers, 0)?.cancel(),
      | "partitionUnregister1" => slot(&self.p_consumers, 1)?.cancel(),
      | "partitionUpstreamFinish" | "bugPartitionFinishDropsBuffered" => {
        running(self.partition.as_mut())?.complete();
        self.s.p_closed = 1;
      },
      | "partitionUpstreamFail" | "bugPartitionCloseSkipsConsumer" => {
        running(self.partition.as_mut())?.fail(StreamError::from_message("upstream failed"));
      },
      | "partitionConsumerVanish0" | "bugVanishedConsumerKeepsPartitionQueue" => {
        vanish(&mut self.p_consumers[0])?;
        self.vanished[2] = true;
      },
      | "partitionHubVanish" | "bugVanishedPartitionHubLeavesConsumer" => vanish(&mut self.partition)?,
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
  assert!(catch_unwind(|| PartitionHub::<u32>::new(0, 0, |_, _| None)).is_err());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn hub_replays_the_runs() {
  let runs: [(&str, usize); 28] = [
    ("mergeVanishedProducersTest", 11),
    ("mergeVanishedActiveProducerTest", 8),
    ("mergeVanishedHubTest", 6),
    ("broadcastVanishedConsumerTest", 14),
    ("broadcastVanishedHubTest", 8),
    ("partitionVanishedConsumerTest", 8),
    ("partitionVanishedHubTest", 7),
    ("mergeHappyPathTest", 8),
    ("mergeRespectsProducerBufferTest", 18),
    ("mergeProducersHaveOwnBuffersTest", 16),
    ("mergeAdmissionAndDrainingTest", 11),
    ("mergeConsumerCancelTest", 6),
    ("broadcastSlowestControlsRateTest", 15),
    ("broadcastCompletionTest", 11),
    ("broadcastFailureNotifiesPendingTest", 8),
    ("broadcastUnregisterDuringRegistrationTest", 11),
    ("partitionRoutingTest", 9),
    ("partitionWaitingElementsAreRoutedTest", 8),
    ("partitionWaitsAgainWithoutConsumersTest", 8),
    ("partitionWaitingForUnknownStopsTest", 6),
    ("partitionUnknownConsumerStopsTest", 7),
    ("partitionStartsAfterTwoConsumersTest", 10),
    ("partitionCountsConsumerThatLeftTest", 6),
    ("partitionWaitingElementGoesWithItsConsumerTest", 7),
    ("partitionUnregisterTest", 9),
    ("partitionCloseNotifiesConsumersTest", 6),
    ("partitionUpstreamFinishTest", 8),
    ("partitionUpstreamFinishWithoutConsumersTest", 4),
  ];
  replay_mbt(SPEC, &runs, Harness::new);
}

/// Each run of the spec takes a bug action. The real hub keeps the rule, so it leaves the run at that
/// action or at a later one.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn hub_rejects_each_broken_hub() {
  let defects: [(&str, &str); 24] = [
    ("bugVanishedProducerStaysLiveTest", "step 5 mergeConsumerWaits.mCompleted: expected false, got true"),
    (
      "bugVanishedConsumerHoldsBroadcastHeadTest",
      "step 11 bugVanishedConsumerHoldsBroadcastHead.bHead: expected 0, got 1",
    ),
    (
      "bugVanishedConsumerKeepsPartitionQueueTest",
      "step 4 bugVanishedConsumerKeepsPartitionQueue.pOutstanding: expected 1, got 0",
    ),
    ("bugVanishedMergeHubLeavesProducerTest", "step 3 bugVanishedMergeHubLeavesProducer.mp0: expected 2, got 3"),
    (
      "bugVanishedBroadcastHubLeavesConsumerTest",
      "step 5 bugVanishedBroadcastHubLeavesConsumer.bc0: expected 2, got 3",
    ),
    (
      "bugVanishedPartitionHubLeavesConsumerTest",
      "step 3 bugVanishedPartitionHubLeavesConsumer.pc0: expected 2, got 3",
    ),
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
    ("bugPartitionIgnoresBackpressureTest", "step 5 bugPartitionIgnoresBackpressure.pOutstanding: expected 3, got 2"),
    ("bugRouteToUnregisteredTest", "step 4 bugRouteToUnregistered.pPend: expected 0, got 1"),
    ("bugPartitionCloseSkipsConsumerTest", "step 3 bugPartitionCloseSkipsConsumer.pc0: expected 2, got 5"),
    ("bugPartitionFinishDropsBufferedTest", "step 4 bugPartitionFinishDropsBuffered.pq0: expected 0, got 1"),
    ("bugWaitingSkipsPartitionerTest", "step 3 bugWaitingSkipsPartitioner.pDropped: expected 0, got 1"),
    ("bugUnknownConsumerDropsTest", "step 3 bugUnknownConsumerDrops.pClosed: expected 0, got 4"),
    ("bugStartsTooEarlyTest", "step 3 bugStartsTooEarly.pOutstanding: expected 1, got 0"),
    ("bugLeaverIsNotCountedTest", "step 5 partitionOfferRefused.pDropped: expected 0, got 1"),
  ];
  assert_rejects_run_mutants(SPEC, &defects, Harness::new);
}
