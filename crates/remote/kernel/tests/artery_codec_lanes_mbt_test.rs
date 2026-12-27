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
  pub(super) use codec_pipeline::{Packet, Pipeline};
  mod quint_replay;
  mod serializing_system;
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
}

use fraktor_remote_kernel::kernel::envelope::PooledFrame;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Packet, Picks, Pipeline, Replayed};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
  None,
  SingleFlush,
  RetainedErrorBuffer,
  SplitPair,
}

struct Harness {
  stream: Pipeline,
  frame: Option<PooledFrame>,
  message: String,
  delivered: Vec<(usize, Packet)>,
  fault: Fault,
}

impl Harness {
  fn new(fault: Fault) -> Self {
    Self { stream: Pipeline::new(2), frame: None, message: String::new(), delivered: Vec::new(), fault }
  }
  fn encode(&mut self, tag: &str) {
    self.stream.assert_returned();
    self.stream.clear_association();
    self.stream.events.lock().unwrap().clear();
    self.message = tag.to_owned();
    self.delivered.clear();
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
      | other => panic!("unknown message {other}"),
    };
    self.frame = self.stream.encode(packet);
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
      | _ => self.delivered = self.stream.consume(frame),
    }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {
        self.frame = None;
        self.delivered.clear();
      },
      | "encode" => self.encode(picks.get::<Value>("m")["tag"].as_str().unwrap()),
      | "consume" => self.consume(),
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
    json!({"state":{"held":self.stream.held(),"lanes":lanes,"sequence":sequence}})
  }
}

fn config() -> Config<RunConfig> {
  Config {
    test_name: "artery_codec_lanes_contract init".into(),
    gen_config: RunConfig {
      spec: "specs/interface/artery_codec_lanes_contract.qnt".into(),
      main: None,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(12),
      max_steps: Some(20),
      seed: "0x2802".into(),
    },
  }
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_codec_lanes_matches_quint_spec() {
  let (driver, log) = drive("init", Harness::new(Fault::None));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "artery_codec_lanes_contract/init")
  } else {
    run_test(driver, config())
  };
  assert_eq!(log.assert_followed(outcome), ["init", "encode", "consume"].map(str::to_owned).into());
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_codec_lanes_rejects_each_mutant() {
  for (fault, field) in
    [(Fault::SingleFlush, "state.lanes"), (Fault::RetainedErrorBuffer, "state.held"), (Fault::SplitPair, "state.lanes")]
  {
    let (driver, log) = drive("init", Harness::new(fault));
    let outcome = if is_cache_mode() {
      replay_cached(driver, "artery_codec_lanes_contract/init")
    } else {
      run_test(driver, config())
    };
    log.assert_rejected(outcome, &["consume"], &[field]);
  }
}
