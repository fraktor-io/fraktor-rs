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

//! Replay of `crates/remote/adaptor-std/specs/interface/remote_peer_subject_verifier_contract.qnt` on both adaptors.
//!
//! Every connection of a walk is a TLS handshake over a loopback socket between two nodes with certificates of the
//! names that the walk picks.

use std::sync::Arc;

use fraktor_remote_adaptor_std::tls::{PeerSubjectVerifier, RustlsEngineProvider, SslSettings};
use fraktor_remote_port::tls::TlsError;
use fraktor_testkit_itf::replay::ReplayMode;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
  certificates::Certificates,
  quint_replay::{drive, drive_broken, replay_cached, Picks, ReplayDriver, Replayed},
  replay::stacks,
  session::{Attempt, Connector, Engines, Refusal, Stack},
};

/// What one side brings to the handshake.
struct Node {
  common_name: Option<String>,
  dns_names: Vec<String>,
  other_names: Vec<String>,
  verifies: bool,
}

/// A value of a sum type with at most a text in it.
#[derive(Deserialize)]
struct Variant {
  tag: String,
  value: Value,
}

impl Node {
  fn new(common_name: &str, dns_names: &[&str]) -> Self {
    let dns_names = dns_names.iter().copied().map(ToOwned::to_owned).collect();
    Self { common_name: Some(common_name.to_owned()), dns_names, other_names: Vec::new(), verifies: true }
  }

  fn pick(picks: &Picks<'_>, side: &str) -> Self {
    let name: Variant = picks.get(&format!("{side}Name"));
    let verifier: Variant = picks.get(&format!("{side}Verifier"));
    Self {
      common_name: name.value.as_str().filter(|_| name.tag == "Named").map(ToOwned::to_owned),
      dns_names: picks.get(&format!("{side}Dns")),
      other_names: picks.get(&format!("{side}Other")),
      verifies: verifier.tag == "PeerSubjectVerifier",
    }
  }

  fn engines(&self, certificates: &Certificates) -> RustlsEngineProvider {
    let own = certificates.issue(self.common_name.as_deref(), &self.dns_names, &self.other_names);
    let engines = certificates.engines(&SslSettings::default(), &own);
    if self.verifies {
      engines.with_peer_subject_verifier(PeerSubjectVerifier::new(&own.certificate).expect("a readable certificate"))
    } else {
      engines
    }
  }
}

struct Harness {
  certificates: Certificates,
  connector: Connector,
  outcome: &'static str,
  /// The names of the peer and of the node that refused it.
  refused_names: [Vec<String>; 2],
  connections: usize,
}

impl Harness {
  fn new(stack: Stack) -> Self {
    let (certificates, connector) = (Certificates::new(), Connector::new(stack));
    Self { certificates, connector, outcome: "Idle", refused_names: Default::default(), connections: 0 }
  }

  fn connect(&mut self, client: &Node, server: &Node) {
    let client: Engines = Arc::new(client.engines(&self.certificates));
    let server = Arc::new(server.engines(&self.certificates));
    let Attempt { client, server, session } = self.connector.connect(server, &client);
    // The verifiers have spoken. The end of the session closes both sockets before the next handshake.
    drop(session);
    (self.outcome, self.refused_names) = match (&client, &server) {
      | (Ok(()), Ok(())) => ("Open", Default::default()),
      | (Err(Refusal::Tls(TlsError::SessionRefused(reason))), Err(_)) => ("ClientRefused", names_in(reason)),
      | (Ok(()), Err(Refusal::Tls(TlsError::SessionRefused(reason)))) => ("ServerRefused", names_in(reason)),
      | other => panic!("no outcome of the spec: {other:?}"),
    };
    self.connections += 1;
  }
}

/// The two lists of names in the reason of a refusal.
fn names_in(reason: &str) -> [Vec<String>; 2] {
  let mut lists = reason.split('[').skip(1).map(|rest| {
    let list = rest.split(']').next().expect("a list");
    list.split(", ").filter(|name| !name.is_empty()).map(ToOwned::to_owned).collect()
  });
  [lists.next().expect("the names of the peer"), lists.next().expect("the local names")]
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => (self.outcome, self.refused_names, self.connections) = ("Idle", Default::default(), 0),
      | "reconnect" => {
        let one = Node::new("one.example.com", &["one.example.com", "example.com"]);
        self.connect(&one, &Node::new("two.example.com", &["two.example.com", "example.com"]));
      },
      // The mutants change the state after a handshake that is the one of `connect`.
      | action if action == "connect" || action.starts_with("mutant") => {
        self.connect(&Node::pick(picks, "client"), &Node::pick(picks, "server"));
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let [peer, own] = &self.refused_names;
    json!({ "state": {
      "outcome": { "tag": self.outcome, "value": null },
      "peerNames": peer,
      "ownNames": own,
      "connections": self.connections,
    } })
  }
}

/// The walks of one replay.
const WALKS: usize = 24;

fn replay(step: &str, mode: ReplayMode, driver: ReplayDriver<Harness>) -> quint_connect::Result<()> {
  let config = Config {
    test_name: format!("remote_peer_subject_verifier {step}"),
    gen_config: RunConfig {
      spec: "../adaptor-std/specs/interface/remote_peer_subject_verifier_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(WALKS),
      max_steps: Some(6),
      seed: "0x509".to_owned(),
    },
  };
  if mode == ReplayMode::Cache {
    replay_cached(driver, &format!("remote_peer_subject_verifier_contract/{step}"))
  } else {
    run_test(driver, config)
  }
}

fn assert_matches_the_spec(mode: ReplayMode) {
  let expected = ["connect", "init", "reconnect"].map(str::to_owned).into();
  for stack in stacks() {
    let (driver, log) = drive("step", Harness::new(stack));
    assert_eq!(log.assert_followed(replay("step", mode, driver)), expected);
  }
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on how the handshake ended.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for name in
    ["IgnoreAlternativeNames", "IgnoreCommonName", "CountOtherNames", "SkipClient", "SkipServer", "WantAllNames"]
  {
    let (step, action) = (format!("mutantStep{name}"), format!("mutant{name}"));
    for stack in stacks() {
      let (driver, log) = drive_broken(&step, Harness::new(stack));
      let outcome = replay(&step, mode, driver);
      log.assert_rejected(outcome, WALKS, &[&action], &["state.outcome", "state.peerNames", "state.ownNames"]);
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_peer_subject_verifier_matches_quint_spec() {
  assert_matches_the_spec(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_peer_subject_verifier_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn remote_peer_subject_verifier_matches_the_cached_walks() {
  assert_matches_the_spec(ReplayMode::Cache);
}

#[test]
fn remote_peer_subject_verifier_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
