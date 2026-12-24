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
  hub::{HubPeerStatus, HubPoll, PartitionHub, PartitionHubConsumer, PartitionHubSource},
};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize};

use crate::mbt_support_test::{action_name, assert_rejects_run_mutants, replay_mbt};

const SPEC: &str = "specs/hub.qnt";

/// The state of the spec that the hub shows.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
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

// Status codes of hub.qnt.
fn consumer_code(consumer: Option<&PartitionHubConsumer<Target>>) -> usize {
  match consumer.map(PartitionHubConsumer::status) {
    | None => 0,
    | Some(HubPeerStatus::Pending) => 1,
    | Some(HubPeerStatus::Active) => 2,
    | Some(HubPeerStatus::Completed) => 3,
    | Some(HubPeerStatus::Detached) => 4,
    | Some(HubPeerStatus::Failed(_)) => 5,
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

/// Drops the handle of a hub or a consumer without any call that says so.
fn vanish<H>(handle: &mut Option<H>) -> Result<(), String> {
  handle.take().map(drop).ok_or_else(|| "the handle is already gone".into())
}

fn slot<P>(slots: &Slots<P>, index: usize) -> Result<&P, String> {
  slots[index].as_ref().ok_or_else(|| format!("peer {index} is not attached"))
}

// `s` holds what the harness counts or requested; `observe` overrides every field the hub exposes.
struct Harness {
  partition: Option<PartitionHub<Target>>,
  p_source: PartitionHubSource<Target>,
  p_consumers: Slots<PartitionHubConsumer<Target>>,
  p_ids: ConsumerIds,
  // Whether consumer 0 dropped its handle.
  vanished: bool,
  s: ModelState,
}

impl Harness {
  fn new() -> Self {
    let p_ids = ConsumerIds::default();
    let partition = partition_hub(0, &p_ids);
    Self {
      p_source: partition.source(),
      partition: Some(partition),
      p_consumers: [None, None],
      p_ids,
      vanished: false,
      s: ModelState::default(),
    }
  }

  fn observe(&self) -> ModelState {
    let queued = |i: usize| self.p_consumers[i].as_ref().map_or(0, PartitionHubConsumer::queued);
    let mut out = self.s.clone();
    let code = |i: usize| consumer_code(self.p_consumers[i].as_ref());
    out.pc0 = if self.vanished { 4 } else { code(0) };
    (out.pc1, out.pq0, out.pq1) = (code(1), queued(0), queued(1));
    // A hub that is gone holds nothing and has stopped.
    out.p_outstanding = self.partition.as_ref().map_or(0, PartitionHub::buffered);
    out.p_pend = out.p_outstanding - queued(0) - queued(1);
    if self.partition.as_ref().is_none_or(PartitionHub::is_stopped) {
      out.p_closed = match self.partition.as_ref().and_then(PartitionHub::failure) {
        | None => 3,
        | Some(error) if error.to_string().contains("upstream failed") => 2,
        | Some(_) => 4,
      };
    }
    out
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
        self.vanished = true;
      },
      | "partitionHubVanish" | "bugVanishedPartitionHubLeavesConsumer" => vanish(&mut self.partition)?,
      | _ => return Ok(false),
    }
    Ok(true)
  }

  // Each bug action replays the real operation it imitates; an action that the hub does not know fails.
  fn apply(&mut self, action: &str) -> Result<(), String> {
    let handled = matches!(action, "init" | "idle") || self.partition_step(action)?;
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
fn a_hub_refuses_an_invalid_buffer_size() {
  assert!(catch_unwind(|| PartitionHub::<u32>::new(0, 0, |_, _| None)).is_err());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn hub_replays_the_runs() {
  let runs: [(&str, usize); 14] = [
    ("partitionVanishedConsumerTest", 8),
    ("partitionVanishedHubTest", 7),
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
  let defects: [(&str, &str); 10] = [
    (
      "bugVanishedConsumerKeepsPartitionQueueTest",
      "step 4 bugVanishedConsumerKeepsPartitionQueue.pOutstanding: expected 1, got 0",
    ),
    (
      "bugVanishedPartitionHubLeavesConsumerTest",
      "step 3 bugVanishedPartitionHubLeavesConsumer.pc0: expected 2, got 3",
    ),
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
