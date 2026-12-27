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

//! Replay delivery failures against the real fanout bridge and its upstream cancellation hook.

use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  attributes::SubscriptionTimeoutMode,
  boundary::{FanoutPublisherBridge, Publisher, Subscriber, Subscription},
  error::StreamError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_run_mutants, replay_mbt};

const SPEC: &str = "specs/interface/fanout_ring_buffer_contract.qnt";

#[derive(Default)]
struct Reader {
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
  reject: AtomicBool,
  rejected: AtomicUsize,
  received: Mutex<Vec<u32>>,
  terminals: AtomicUsize,
}

impl Reader {
  fn request(&self) {
    let subscription = self.subscription.lock().unwrap().clone().expect("subscribed");
    subscription.request(1).expect("request one");
  }
}

impl Subscriber<u32> for Reader {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().unwrap() = Some(subscription);
    Ok(())
  }

  fn on_next(&self, item: u32) -> Result<(), StreamError> {
    if self.reject.load(Ordering::SeqCst) {
      self.rejected.fetch_add(1, Ordering::SeqCst);
      return Err(StreamError::from_message("reader rejected delivery"));
    }
    self.received.lock().unwrap().push(item);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.terminals.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.terminals.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  sub_count: usize,
  expected_used: usize,
  stage_state: usize,
  c1_pos: usize,
}

struct Fanout {
  bridge: Arc<FanoutPublisherBridge<u32>>,
  readers: Vec<Arc<Reader>>,
  cancellations: Arc<AtomicUsize>,
  sent: u32,
}

impl Fanout {
  fn new() -> Self {
    let bridge = FanoutPublisherBridge::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
    let cancellations = Arc::new(AtomicUsize::new(0));
    let count = cancellations.clone();
    bridge.set_upstream_cancel_hook(move || {
      count.fetch_add(1, Ordering::SeqCst);
    });
    Self { bridge, readers: Vec::new(), cancellations, sent: 0 }
  }
}

impl ReplayDriver for Fanout {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "Subscribe" => {
        let reader = Arc::new(Reader::default());
        self.bridge.subscribe(reader.clone()).unwrap();
        self.readers.push(reader);
      },
      | "Push" => {
        self.sent += 1;
        assert!(self.bridge.push_upstream(self.sent), "fanout refused element {}", self.sent);
      },
      | "RejectNext" => {
        let reader = self.readers.last().expect("a reader to reject delivery");
        reader.reject.store(true, Ordering::SeqCst);
        reader.request();
        assert_eq!(reader.rejected.load(Ordering::SeqCst), 1, "on_next rejection count");
      },
      | "Receive" => self.readers[0].request(),
      | action => panic!("unexpected fanout action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Observation> {
    let cancelled = self.cancellations.load(Ordering::SeqCst);
    assert_eq!(cancelled, usize::from(self.bridge.is_stage_completed()), "upstream cancellations");
    for reader in &self.readers {
      assert_eq!(reader.terminals.load(Ordering::SeqCst), 0, "unexpected terminal callback");
    }
    let c1_pos = self.readers.first().map_or(0, |reader| {
      let items = reader.received.lock().unwrap();
      assert!(items.iter().copied().eq(1..=items.len() as u32), "survivor lost delivery order: {items:?}");
      items.len()
    });
    Ok(Observation {
      sub_count: self.bridge.subscriber_count(),
      expected_used: self.bridge.buffered_len(),
      stage_state: cancelled,
      c1_pos,
    })
  }
}

impl Driver for Fanout {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Fanout> for Observation {
  fn from_driver(driver: &Fanout) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_rejection_replays_all_runs() {
  let runs = [("fanoutRejectedDeliveryKeepsPeerTest", 8), ("fanoutLastReaderRejectsTest", 4)];
  replay_mbt(SPEC, &runs, Fanout::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fanout_rejection_rejects_broken_traces() {
  let mutants = [
    ("bugRejectedReaderKeptTest", "step 4 RejectNext.subCount: expected 2, got 1"),
    ("bugSurvivorStalledTest", "step 5 Receive.c1Pos: expected 0, got 1"),
  ];
  assert_rejects_run_mutants(SPEC, &mutants, Fanout::new);
}
