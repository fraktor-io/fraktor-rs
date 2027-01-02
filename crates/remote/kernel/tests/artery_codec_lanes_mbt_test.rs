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
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod codec_pipeline;
  pub(super) use codec_pipeline::{Binding, Failures, Packet, Pipeline};
  mod flush_serializer;
  mod quint_replay;
  mod scripted_failure;
  pub(super) use scripted_failure::FailureKind;
  mod serializing_system;
  mod stage_pipe;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod system_envelopes;
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed};
  pub(super) use system_envelopes::{encode_system_envelope, FailedStep, Refusal};
}

use std::{collections::BTreeSet, time::Duration};

use fraktor_remote_kernel::kernel::envelope::PooledFrame;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Result as ReplayResult,
};
use serde_json::{json, Value};
use support::{
  drive, encode_system_envelope, is_cache_mode, replay_cached, Binding, FailedStep, FailureKind, Failures, Log, Packet,
  Picks, Pipeline, Refusal, Replayed,
};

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
  /// Takes a system message for an ordinary one, so that the stream goes on behind it.
  OrdinarySystemMessage,
  /// Ends the stream at the panic of a serializer, as the interpreter does with a panic that nobody catches.
  StopAtPanic,
  /// The cause in the log has the right text, and another class.
  WrongCauseKind,
}

const RETRY_INTERVAL: Duration = Duration::from_millis(50);

struct Harness {
  stream: Pipeline,
  frame: Option<PooledFrame>,
  message: String,
  delivered: Vec<(usize, Packet)>,
  fault: Fault,
  binding: Option<Binding>,
  failures: Failures,
  cause: Option<FailureKind>,
  stopped: bool,
}

impl Harness {
  fn new(fault: Fault, binding: Option<Binding>, are_hostile: bool) -> Self {
    let failures = Failures { are_hostile, have_wrong_kind: fault == Fault::WrongCauseKind };
    Self {
      stream: Pipeline::with_failures(2, binding, failures),
      frame: None,
      message: String::new(),
      delivered: Vec::new(),
      fault,
      binding,
      failures,
      cause: None,
      stopped: false,
    }
  }
  /// Takes what the log says of the message, which is one entry when the serializer `failed`.
  fn take_cause(&mut self, failed: bool) {
    let reports = self.stream.take_reports();
    assert_eq!(reports.len(), usize::from(failed), "the log of {}: {reports:?}", self.message);
    self.cause = reports.first().and_then(|(_, kind)| *kind);
  }
  fn encode_system(&mut self, panics: bool) {
    if self.fault == Fault::OrdinarySystemMessage {
      self.frame = self.stream.encode(if panics { Packet::EncodePanic } else { Packet::EncodeError });
      self.take_cause(true);
      return;
    }
    // Each of the three calls of the encoder fails in turn. They must not differ.
    let outcomes = [FailedStep::Identifier, FailedStep::Manifest, FailedStep::Payload].map(|step| {
      let (stopped, reports) = encode_system_envelope(Refusal { step, panics, failures: self.failures });
      let [(_, cause)] = reports.as_slice() else { panic!("one report: {reports:?}") };
      (stopped, *cause)
    });
    assert!(outcomes.iter().all(|outcome| *outcome == outcomes[0]), "the calls differ: {outcomes:?}");
    (self.stopped, self.cause) = outcomes[0];
  }
  fn encode(&mut self, tag: &str) {
    self.stream.assert_returned();
    self.stream.clear_association();
    self.stream.events.lock().unwrap().clear();
    self.message = tag.to_owned();
    self.delivered.clear();
    self.stream.reached = false;
    self.cause = None;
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
      | "DecodePanic" => Packet::DecodePanic,
      | "EncodeError" => Packet::EncodeError,
      | "EncodePanic" => Packet::EncodePanic,
      | "SystemError" => return self.encode_system(false),
      | "SystemPanic" => return self.encode_system(true),
      | "Deployed" => Packet::Deployed(1),
      | other => panic!("unknown message {other}"),
    };
    self.frame = self.stream.encode(packet);
    self.take_cause(matches!(tag, "EncodeError" | "EncodePanic"));
    self.stopped = self.fault == Fault::StopAtPanic && tag == "EncodePanic";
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
    self.take_cause(matches!(self.message.as_str(), "BadPayload" | "DecodePanic"));
    self.stopped = self.fault == Fault::StopAtPanic && self.message == "DecodePanic";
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
      | "init" | "restart" => {
        self.frame = None;
        self.delivered.clear();
        self.stream.cancel_decoder();
        self.stream.assert_returned();
        self.stream = Pipeline::with_failures(2, self.binding, self.failures);
        (self.cause, self.stopped) = (None, false);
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
    let cause = self.cause.map_or_else(|| "NoCause".to_owned(), |kind| format!("{kind:?}"));
    json!({"state": {
      "held": self.stream.held(), "lanes": lanes, "sequence": sequence, "reached": self.stream.reached,
      "cause": {"tag": cause, "value": null}, "stopped": self.stopped,
    }})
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

fn replay(is_cached: bool, walk: &str, harness: Harness) -> (ReplayResult<()>, Log) {
  let (driver, log) = drive(walk, harness);
  let outcome = match (is_cached, walk) {
    | (true, "absentStep") => replay_cached(driver, "artery_codec_lanes_contract/absentStep"),
    | (true, _) => replay_cached(driver, "artery_codec_lanes_contract/init"),
    | (false, "absentStep") => run_test(driver, config("absentStep", 4, 30)),
    | (false, _) => run_test(driver, config("step", 24, 20)),
  };
  (outcome, log)
}

fn actions(names: &[&str]) -> BTreeSet<String> {
  names.iter().map(|name| (*name).to_owned()).collect()
}

/// The failures of the serializer also panic when they are formatted or dropped, in the last walks of each list.
fn assert_matches(is_cached: bool) {
  for (binding, are_hostile) in
    [(None, false), (Some(Binding::Artery(42)), false), (Some(Binding::OwnFlush), false), (None, true)]
  {
    let (outcome, log) = replay(is_cached, "step", Harness::new(Fault::None, binding, are_hostile));
    let taken = actions(&["init", "encode", "consume", "retry", "create", "restart"]);
    assert_eq!(log.assert_followed(outcome), taken);
  }
  for are_hostile in [false, true] {
    let (outcome, log) = replay(is_cached, "absentStep", Harness::new(Fault::None, None, are_hostile));
    let taken = actions(&["init", "encodeDeployed", "consume", "retry", "encode", "create", "restart"]);
    assert_eq!(log.assert_followed(outcome), taken);
  }
}

fn assert_rejects(is_cached: bool) {
  let handed_over = ["state.held", "state.lanes", "state.sequence"];
  for (fault, walk, actions, fields) in [
    (Fault::SingleFlush, "step", &["consume"][..], &["state.lanes"][..]),
    (Fault::RetainedErrorBuffer, "step", &["consume"], &["state.held"]),
    (Fault::SplitPair, "step", &["consume"], &["state.lanes"]),
    (Fault::NoRetry, "absentStep", &["consume"], &handed_over),
    (Fault::HalvedRetries, "absentStep", &["retry"], &handed_over),
    (Fault::OrdinarySystemMessage, "step", &["encode"], &["state.stopped"]),
    (Fault::StopAtPanic, "step", &["encode", "consume"], &["state.stopped"]),
    (Fault::WrongCauseKind, "step", &["encode", "consume"], &["state.cause"]),
  ] {
    let (outcome, log) = replay(is_cached, walk, Harness::new(fault, None, false));
    log.assert_rejected(outcome, actions, fields);
  }
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_codec_lanes_matches_quint_spec() {
  assert_matches(is_cache_mode());
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_codec_lanes_rejects_each_mutant() {
  assert_rejects(is_cache_mode());
}

#[test]
fn artery_codec_lanes_follow_the_cached_walks() {
  assert_matches(true);
}

#[test]
fn artery_codec_lanes_differ_from_each_mutant_in_the_cached_walks() {
  assert_rejects(true);
}
