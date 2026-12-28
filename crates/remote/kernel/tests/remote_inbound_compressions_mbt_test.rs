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

//! The advertisement timers of the decoder stage with two peers: the replay of
//! `specs/interface/remote_inbound_compressions_contract.qnt` on the real stage, and the life of the timers (#2805).

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  mod serializing_system;
  mod stage_pipe;
  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed};
  mod two_peer_decoder;
  pub(super) use two_peer_decoder::TwoPeerDecoder;
}

use fraktor_remote_kernel::kernel::compression::TableKind;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Result as ReplayResult,
};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed, TwoPeerDecoder};

impl Replayed for TwoPeerDecoder {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    self.clear_sent();
    let uid = || picks.get::<u64>("uid");
    match action {
      | "connect" => self.connect(uid()),
      | "quarantine" => self.quarantine(uid()),
      | "forget" => self.forget(uid()),
      | "close" => self.close(uid()),
      | "toggleStream" => self.toggle_stream(uid()),
      | "receive" => self.receive(uid()),
      | "lookUp" => self.look_up(uid()),
      | "acknowledgeRefs" => self.acknowledge(uid(), TableKind::ActorRef),
      | "acknowledgeManifests" => self.acknowledge(uid(), TableKind::Manifest),
      | "advance" => self.advance(1),
      | init if init.starts_with("init") => *self = Self::new(),
      | other => panic!("unknown action {other}"),
    }
  }

  fn observe(&self) -> Value {
    let sent = self.sent();
    let offer = |of: TableKind, to: u64| {
      let mut offers = sent.iter().filter(|(kind, peer, ..)| (*kind, *peer) == (of, to));
      let offer = offers.next();
      assert_eq!(offers.next(), None, "one step offers peer {to} one table of {of:?}");
      offer.map_or(json!({"sent": false, "version": 0, "own": false, "foreign": false}), |(_, _, version, names)| {
        let (own, foreign) = (names.contains(&to), names.iter().any(|name| *name != to));
        json!({"sent": true, "version": version, "own": own, "foreign": foreign})
      })
    };
    json!({"state": {
      "refs10": offer(TableKind::ActorRef, 10),
      "refs20": offer(TableKind::ActorRef, 20),
      "manifests10": offer(TableKind::Manifest, 10),
      "manifests20": offer(TableKind::Manifest, 20),
    }})
  }
}

fn replay(init: &str, step: Option<&str>) -> (ReplayResult<()>, Log) {
  let (driver, log) = drive(init, TwoPeerDecoder::new());
  if is_cache_mode() {
    // The walks that follow the rules have one entry for each step.
    let entry = step.filter(|_| init == "init").unwrap_or(init);
    return (replay_cached(driver, &format!("remote_inbound_compressions_contract/{entry}")), log);
  }
  let config = Config {
    test_name: format!("remote_inbound_compressions {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_inbound_compressions_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: step.map(str::to_owned),
      max_samples: Some(if init == "init" { 20 } else { 10 }),
      max_steps: Some(30),
      seed: "0x2805".to_owned(),
    },
  };
  (run_test(driver, config), log)
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn remote_inbound_compressions_match_quint_spec() {
  let (outcome, log) = replay("init", None);
  let taken = log.assert_followed(outcome);
  let all = [
    "acknowledgeManifests",
    "acknowledgeRefs",
    "advance",
    "close",
    "connect",
    "forget",
    "init",
    "lookUp",
    "quarantine",
    "receive",
    "toggleStream",
  ];
  assert_eq!(taken.into_iter().collect::<Vec<_>>(), all);
  for (step, taken) in [
    ("silentStep", &["advance", "connect", "init", "receive"][..]),
    ("churnStep", &["advance", "connect", "forget", "init", "quarantine", "receive"]),
  ] {
    let (outcome, log) = replay("init", Some(step));
    assert_eq!(log.assert_followed(outcome).into_iter().collect::<Vec<_>>(), taken);
  }
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn remote_inbound_compressions_reject_each_mutant() {
  let sent = ["state.refs10", "state.refs20", "state.manifests10", "state.manifests20"];
  for (init, step) in [
    ("initResendsForever", Some("silentStep")),
    ("initKeepsTables", Some("churnStep")),
    ("initClosesOneKind", Some("churnStep")),
    ("initOffersToQuarantined", Some("churnStep")),
    ("initMixesPeers", None),
  ] {
    let (outcome, log) = replay(init, step);
    log.assert_rejected(outcome, &["advance"], &sent);
  }
}

/// What a tick sends: kind, peer, table version, and the peers whose names are in the table.
fn offer(kind: TableKind, peer: u64, version: u8) -> (TableKind, u64, u8, Vec<u64>) {
  (kind, peer, version, vec![peer])
}

#[test]
fn an_offer_without_an_acknowledgement_is_resent_three_times_and_given_up() {
  let mut decoder = TwoPeerDecoder::new();
  decoder.connect(10);
  decoder.receive(10);
  for attempt in 0..4 {
    decoder.advance(2);
    assert!(decoder.sent().contains(&offer(TableKind::ActorRef, 10, 1)), "attempt {attempt}");
    decoder.clear_sent();
  }
  decoder.advance(2);
  assert!(decoder.sent().iter().all(|(kind, ..)| *kind == TableKind::Manifest), "the actor refs are given up");
  decoder.clear_sent();
  decoder.receive(10);
  decoder.advance(2);
  assert!(decoder.sent().contains(&offer(TableKind::ActorRef, 10, 2)), "the next table has the next version");
}

#[test]
fn an_acknowledgement_ends_the_resends_of_that_peer_and_kind_only() {
  let mut decoder = TwoPeerDecoder::new();
  for peer in [10, 20] {
    decoder.connect(peer);
    decoder.receive(peer);
  }
  decoder.advance(3);
  let kinds = [TableKind::ActorRef, TableKind::Manifest];
  assert_eq!(decoder.sent(), kinds.map(|kind| [10, 20].map(|peer| offer(kind, peer, 1))).concat());
  decoder.acknowledge(10, TableKind::ActorRef);
  decoder.clear_sent();
  decoder.advance(3);
  let resent = decoder.sent();
  assert!(!resent.contains(&offer(TableKind::ActorRef, 10, 1)));
  for expected in
    [offer(TableKind::ActorRef, 20, 1), offer(TableKind::Manifest, 10, 1), offer(TableKind::Manifest, 20, 1)]
  {
    assert!(resent.contains(&expected), "{expected:?} is resent");
  }
}

// The tables belong to the transport (`ArteryTransport.scala:313-317`), the timers to the stage (`Codecs.scala:407-419`).
#[test]
fn the_tables_outlive_the_decoder_and_its_timers_do_not() {
  let mut decoder = TwoPeerDecoder::new();
  decoder.connect(10);
  decoder.receive(10);
  decoder.advance(2);
  decoder.clear_sent();
  decoder.stop();
  decoder.advance(6);
  assert_eq!(decoder.sent(), [], "a stopped decoder sends nothing");
  decoder.restart();
  decoder.advance(2);
  assert_eq!(decoder.sent(), [offer(TableKind::ActorRef, 10, 1)], "the offer goes on");
}

#[test]
fn a_disabled_kind_has_no_timer() {
  let mut decoder = TwoPeerDecoder::without_actor_refs();
  decoder.connect(10);
  decoder.receive(10);
  decoder.advance(6);
  assert_eq!(decoder.sent(), [offer(TableKind::Manifest, 10, 1), offer(TableKind::Manifest, 10, 1)]);
}
