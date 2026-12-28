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

//! Replay the Artery lane contract on the real interpreter and buffer pool.

extern crate fraktor_remote_testkit;

mod support {
  mod codec_pipeline;
  pub(super) use codec_pipeline::{Binding, Packet, Pipeline};
  mod flush_serializer;
  mod quint_replay;
  mod serializing_system;
  mod stage_pipe;
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed};
}

use std::time::Duration;

use fraktor_remote_kernel::kernel::envelope::PooledFrame;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Result as ReplayResult,
};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Binding, Log, Packet, Picks, Pipeline, Replayed};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
  None,
  SingleFlush,
  RetainedErrorBuffer,
  SplitPair,
  /// Hands a message for an actor that is not created yet over at once.
  NoRetry,
  /// Uses two retries up where the contract uses one.
  HalvedRetries,
}

const RETRY_INTERVAL: Duration = Duration::from_millis(50);

struct Harness {
  stream: Pipeline,
  frame: Option<PooledFrame>,
  message: String,
  delivered: Vec<(usize, Packet)>,
  fault: Fault,
  binding: Option<Binding>,
}

impl Harness {
  fn new(fault: Fault, binding: Option<Binding>) -> Self {
    Self {
      stream: Pipeline::new(2, binding),
      frame: None,
      message: String::new(),
      delivered: Vec::new(),
      fault,
      binding,
    }
  }
  fn encode(&mut self, tag: &str) {
    self.stream.assert_returned();
    self.stream.clear_association();
    self.stream.events.lock().unwrap().clear();
    self.message = tag.to_owned();
    self.delivered.clear();
    self.stream.reached = false;
    let packet = match tag {
      | "KnownHandshake" => {
        self.stream.associate();
        Packet::Handshake
      },
      | "InitialHandshake" => Packet::Handshake,
      | "Flush" | "Cancel" => Packet::Flush,
      | "OrderedPair" => {
        self.stream.associate();
        Packet::Data(1)
      },
      | "BadHeader" => Packet::Data(1),
      | "BadPayload" => Packet::BadPayload,
      | "EncodeError" => Packet::EncodeError,
      | "Deployed" => Packet::Deployed(1),
      | other => panic!("unknown message {other}"),
    };
    self.frame = self.stream.encode(packet);
    let failures = usize::from(tag == "EncodeError");
    assert_eq!(self.stream.take_reports().len(), failures, "reported encoding failures of {tag}");
  }
  fn consume(&mut self) {
    let frame = self.frame.take().expect("frame from encoder");
    match self.message.as_str() {
      | "Cancel" => self.stream.cancel_flush(frame),
      | "BadHeader" => {
        let pool = self.stream.pool.clone();
        let mut broken = pool.acquire();
        broken.bytes_mut().extend_from_slice(&[1, 0, 0, 0, 255]);
        drop(frame);
        self.delivered = self.stream.consume(PooledFrame::new(pool, broken));
      },
      | "Flush" if self.fault == Fault::SingleFlush => {
        self.stream.reset_flush(1);
        self.delivered = self.stream.consume(frame);
      },
      | "OrderedPair" => {
        self.delivered = self.stream.consume(frame);
        self.stream.advertise();
        if self.fault == Fault::SplitPair {
          let second = self.stream.encode(Packet::Data(2)).unwrap();
          self.delivered.extend(self.stream.route(second, |lane| 1 - lane));
        } else {
          self.delivered.extend(self.stream.send(Packet::Data(2)));
        }
      },
      | "BadPayload" if self.fault == Fault::RetainedErrorBuffer => {
        let pool = self.stream.pool.clone();
        let mut copy = pool.acquire();
        copy.bytes_mut().extend_from_slice(frame.bytes());
        self.delivered = self.stream.consume(PooledFrame::new(pool, copy));
        self.frame = Some(frame);
      },
      | "Deployed" if self.fault == Fault::NoRetry => {
        self.delivered = self.stream.consume(frame);
        while self.stream.is_waiting() {
          self.retry();
        }
      },
      | _ => self.delivered = self.stream.consume(frame),
    }
    let rejected = usize::from(self.message == "BadPayload");
    assert_eq!(self.stream.take_reports().len(), rejected, "reported rejections of {}", self.message);
  }
  fn retry(&mut self) {
    self.delivered = self.stream.advance(RETRY_INTERVAL);
    if self.fault == Fault::HalvedRetries && self.stream.is_waiting() {
      self.delivered = self.stream.advance(RETRY_INTERVAL);
    }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {
        self.frame = None;
        self.delivered.clear();
        self.stream.cancel_decoder();
        self.stream.assert_returned();
        self.stream = Pipeline::new(2, self.binding);
      },
      | "encode" => self.encode(picks.get::<Value>("m")["tag"].as_str().unwrap()),
      | "encodeDeployed" => self.encode("Deployed"),
      | "consume" => self.consume(),
      | "retry" => self.retry(),
      | "create" => self.stream.deploy(),
      | other => panic!("unknown action {other}"),
    }
  }
  fn observe(&self) -> Value {
    let lanes: Vec<_> = self.delivered.iter().map(|(lane, _)| *lane).collect();
    let sequence: Vec<_> = self
      .delivered
      .iter()
      .filter_map(|(_, msg)| match msg {
        | Packet::Data(n) => Some(*n),
        | _ => None,
      })
      .collect();
    json!({"state":{"held":self.stream.held(),"lanes":lanes,"sequence":sequence,"reached":self.stream.reached}})
  }
}

fn config(step: &str, max_samples: usize, max_steps: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("artery_codec_lanes_contract {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/artery_codec_lanes_contract.qnt".into(),
      main: None,
      init: Some("init".into()),
      step: Some(step.into()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: "0x2802".into(),
    },
  }
}

fn replay(walk: &str, fault: Fault, binding: Option<Binding>) -> (ReplayResult<()>, Log) {
  let (driver, log) = drive(walk, Harness::new(fault, binding));
  let outcome = match (is_cache_mode(), walk) {
    | (true, "absentStep") => replay_cached(driver, "artery_codec_lanes_contract/absentStep"),
    | (true, _) => replay_cached(driver, "artery_codec_lanes_contract/init"),
    | (false, "absentStep") => run_test(driver, config("absentStep", 4, 30)),
    | (false, _) => run_test(driver, config("step", 24, 20)),
  };
  (outcome, log)
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_codec_lanes_matches_quint_spec() {
  let actions = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
  for binding in [None, Some(Binding::Artery(42)), Some(Binding::OwnFlush)] {
    let (outcome, log) = replay("step", Fault::None, binding);
    assert_eq!(log.assert_followed(outcome), actions(&["init", "encode", "consume", "retry", "create"]));
  }
  let (outcome, log) = replay("absentStep", Fault::None, None);
  assert_eq!(
    log.assert_followed(outcome),
    actions(&["init", "encodeDeployed", "consume", "retry", "encode", "create"])
  );
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_codec_lanes_rejects_each_mutant() {
  let handed_over = ["state.held", "state.lanes", "state.sequence"];
  for (fault, walk, action, fields) in [
    (Fault::SingleFlush, "step", "consume", &["state.lanes"][..]),
    (Fault::RetainedErrorBuffer, "step", "consume", &["state.held"]),
    (Fault::SplitPair, "step", "consume", &["state.lanes"]),
    (Fault::NoRetry, "absentStep", "consume", &handed_over),
    (Fault::HalvedRetries, "absentStep", "retry", &handed_over),
  ] {
    let (outcome, log) = replay(walk, fault, None);
    log.assert_rejected(outcome, &[action], fields);
  }
}
