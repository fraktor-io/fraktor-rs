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

//! Real-runtime 1:1 MBT replay for `crates/fraktor-stream-kernel/specs/hub.qnt`.

use std::{
  collections::BTreeMap,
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
use serde::Deserialize;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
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
  b_lock_held: bool,
  b_in_callback: bool,
  pc0: usize,
  pc1: usize,
  pq0: usize,
  pq1: usize,
  p_pend: usize,
  p_dropped: usize,
  p_closed: usize,
  p_outstanding: usize,
}

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  #[serde(flatten)]
  st: ModelState,
}

type TraceMap = BTreeMap<String, Vec<TraceRow>>;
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
      merge: MergeHub::new(2),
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
    (out.b_lock_held, out.b_in_callback) = (false, false);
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
      | "mergeProducerPush" => first_where(&self.producers, active)?.push(7).unwrap_or_default(),
      | "mergeConsumerPull" | "mergeDrainComplete" | "bugDrainCompletesWithBuffered" => match self.merge.pull() {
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
  fn step(&mut self, action: &str) -> Result<(), String> {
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

// The model splits a registration and an Initialize callback into a held and a released step;
// the real hub runs each inside one call, so the state is compared once the model releases.
fn replay_run(run: &str, rows: &[TraceRow]) -> Result<(), String> {
  let mut harness = Harness::new();
  for (idx, row) in rows.iter().enumerate() {
    let action = row.action.as_str();
    harness.step(action)?;
    let next = rows.get(idx + 1).map(|r| r.action.as_str());
    if matches!(next, Some("broadcastReleaseLock" | "broadcastExitCallback")) {
      continue;
    }
    let actual = harness.observe();
    if actual != row.st {
      return Err(format!("{run} step {idx} ({action}) diverged:\n  expected: {:?}\n  actual:   {actual:?}", row.st));
    }
  }
  Ok(())
}

#[test]
fn replays_hub_positive_traces() {
  assert!(catch_unwind(|| BroadcastHub::<u32>::new(3)).is_err());
  assert!(catch_unwind(|| PartitionHub::<u32>::new(0, |_, _| None)).is_err());
  let traces: TraceMap = serde_json::from_str(include_str!("hub_traces.json")).expect("trace JSON");
  assert_eq!(traces.len(), 12);
  for (run, rows) in &traces {
    replay_run(run, rows).unwrap_or_else(|err| panic!("positive trace failed: {err}"));
  }
}

#[test]
fn rejects_hub_defect_traces() {
  let defects: TraceMap = serde_json::from_str(include_str!("hub_defects_traces.json")).expect("defect JSON");
  // Each run diverges at its bug action.
  let expected: [(&str, usize); 11] = [
    ("bugAdmitAfterProducerSwapWhileDrainingTest", 5),
    ("bugAdmitWhileDrainingTest", 2),
    ("bugCloseSkipsPendingRegistrationTest", 3),
    ("bugDrainCompletesWithBufferedTest", 5),
    ("bugHeadPassesSlowConsumerTest", 10),
    ("bugPartitionCloseSkipsConsumerTest", 2),
    ("bugPartitionFinishDropsBufferedTest", 3),
    ("bugPartitionIgnoresBackpressureTest", 4),
    ("bugPublishBeyondBufferTest", 3),
    ("bugRouteToUnregisteredTest", 3),
    ("bugStopLeavesQueuedRegisterTest", 2),
  ];
  assert_eq!(defects.len(), expected.len());
  for (run, step) in expected {
    let divergence = replay_run(run, &defects[run]).expect_err("defect trace matched real runtime");
    let needle = format!("{run} step {step} (");
    assert!(divergence.contains(&needle), "expected `{needle}` for {run}, got: {divergence}");
  }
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
