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

//! Replay of `crates/remote/kernel/specs/interface/remote_stream_connection_contract.qnt` on both adaptors (#2802).

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, sync::Arc, thread};

use fraktor_remote_adaptor_std::tls::RustlsEngineProvider;
use fraktor_remote_kernel::kernel::artery::tcp::ConnectionFlows;
use fraktor_remote_port::tls::TlsError;
use quint_connect::runner::{run_test, Config, RunConfig};
use rustls::{
  pki_types::ServerName, version::TLS13, ClientConfig, ClientConnection, Connection, ServerConfig, ServerConnection,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
  super::remote_tls::{
    drive, drive_broken_watched, is_cache_mode, patience, replay_cached, Certificates, Engines, Picks, Replayed, Watch,
  },
  node::{settings, HOST},
  Adaptor, Node, Peer, Seen, StreamedConnection,
};

/// A value of a sum type without fields.
#[derive(Deserialize)]
struct Variant {
  tag: String,
}

fn pick(picks: &Picks<'_>, name: &str) -> String {
  picks.get::<Variant>(name).tag
}

/// The flows of both transports, and the TLS configurations of the peer.
struct Flows {
  plain: ConnectionFlows,
  tls: ConnectionFlows,
  /// Its engine provider refuses every session.
  refusing: ConnectionFlows,
  server: Arc<ServerConfig>,
  client: Arc<ClientConfig>,
}

impl Flows {
  fn new(node: &Node) -> Self {
    let certificates = Certificates::new();
    let (server, client) = (
      certificates.server_config(&certificates.server, &TLS13),
      certificates.client_config(Some(&certificates.client), &TLS13),
    );
    let refuse = |_: &str, _: &_| Err(TlsError::SessionRefused("verdict of the walk".to_owned()));
    let provider = || RustlsEngineProvider::new(Arc::clone(&server), Arc::clone(&client));
    let tls = |engines: Engines| node.flows(&settings(true, |_| {}), Some(engines));
    Self {
      plain: node.flows(&settings(false, |_| {}), None),
      tls: tls(Arc::new(provider())),
      refusing: tls(Arc::new(provider().with_client_verifier(refuse).with_server_verifier(refuse))),
      server,
      client,
    }
  }

  /// The TLS side of the peer of a connection in `role`.
  fn peer(&self, role: &str) -> Connection {
    if role == "Outbound" {
      ServerConnection::new(Arc::clone(&self.server)).expect("server").into()
    } else {
      let name = ServerName::try_from(HOST).expect("name");
      ClientConnection::new(Arc::clone(&self.client), name).expect("client").into()
    }
  }
}

struct Current {
  transport: String,
  role: String,
  connection: StreamedConnection,
  /// `None` when there was no peer, or when it has reset the connection.
  peer: Option<Peer>,
  input_ended: bool,
  output_cancelled: bool,
  peer_ended: bool,
  /// How many bytes of each direction are no messages of the walk.
  greeting: usize,
  received_before_reset: usize,
}

impl Current {
  fn new(transport: &str, role: &str, (connection, peer): (StreamedConnection, Option<Peer>)) -> Self {
    Self {
      transport: transport.to_owned(),
      role: role.to_owned(),
      connection,
      peer,
      input_ended: false,
      output_cancelled: false,
      peer_ended: false,
      greeting: 0,
      received_before_reset: 0,
    }
  }

  fn peer(&self) -> &Peer {
    self.peer.as_ref().expect("a peer")
  }

  fn observe(&self, connections: usize) -> Value {
    let StreamedConnection { input, output, .. } = &self.connection;
    let input = match (self.input_ended, input.is_cancelled()) {
      | (true, _) => "InputEnded",
      | (false, true) => "InputCancelled",
      | (false, false) => "InputRunning",
    };
    let ended = match output.end() {
      | _ if self.output_cancelled => "OutputCancelled",
      | None => "OutputRunning",
      | Some(Ok(())) => "OutputCompleted",
      | Some(Err(_)) => "OutputFailed",
    };
    let peer = match self.peer.as_ref().map(Peer::seen) {
      | None => "PeerGone",
      | Some(Seen::Nothing) => "PeerConnected",
      | Some(Seen::End) => "PeerSeesEnd",
      | Some(Seen::Reset) => "PeerSeesReset",
    };
    let sent = self.peer.as_ref().map_or(self.received_before_reset, |peer| peer.len() - self.greeting.min(peer.len()));
    json!({ "state": {
      "transport": { "tag": self.transport, "value": null },
      "role": { "tag": self.role, "value": null },
      "input": { "tag": input, "value": null },
      "output": { "tag": ended, "value": null },
      "peer": { "tag": peer, "value": null },
      "peerEnded": self.peer_ended,
      "sent": sent,
      "received": output.len() - self.greeting.min(output.len()),
      "connections": connections,
    } })
  }
}

/// The connection ends before the node under it.
struct Harness {
  current: Rc<RefCell<Option<Current>>>,
  flows: Flows,
  connections: usize,
  node: Node,
}

fn observe(current: Option<&Current>, connections: usize) -> Value {
  let idle = || {
    json!({ "state": {
      "transport": { "tag": "Plain", "value": null },
      "role": { "tag": "Outbound", "value": null },
      "input": { "tag": "InputIdle", "value": null },
      "output": { "tag": "OutputIdle", "value": null },
      "peer": { "tag": "PeerGone", "value": null },
      "peerEnded": false,
      "sent": 0,
      "received": 0,
      "connections": connections,
    } })
  };
  current.map_or_else(idle, |current| current.observe(connections))
}

impl Harness {
  fn new(adaptor: Adaptor) -> Self {
    let node = Node::start(adaptor);
    Self { flows: Flows::new(&node), node, current: Rc::default(), connections: 0 }
  }

  fn open(&self, flows: &ConnectionFlows, transport: &str, role: &str) -> (StreamedConnection, Peer) {
    let tls = (transport == "Tls").then(|| self.flows.peer(role));
    match role {
      | "Outbound" => self.node.connect(flows, tls),
      | "Inbound" => self.node.accept(flows, tls),
      | other => panic!("unknown role `{other}`"),
    }
  }

  fn replace(&mut self, current: Current) {
    self.current.replace(Some(current));
    self.connections += 1;
  }

  fn on_current(&self, act: impl FnOnce(&mut Current)) {
    act(self.current.borrow_mut().as_mut().expect("a connection"));
  }

  fn connect(&mut self, transport: &str, role: &str) {
    let flows = if transport == "Tls" { &self.flows.tls } else { &self.flows.plain };
    let (connection, peer) = self.open(flows, transport, role);
    connection.greet(&peer);
    let current = Current::new(transport, role, (connection, Some(peer)));
    self.replace(Current { greeting: 1, ..current });
  }

  fn refuse_session(&mut self, role: &str) {
    let (connection, peer) = self.open(&self.flows.refusing, "Tls", role);
    self.replace(Current::new("Tls", role, (connection, Some(peer))));
  }

  /// Connects to a port that nobody listens on.
  fn refuse_connection(&mut self, transport: &str) {
    let flows = if transport == "Tls" { &self.flows.tls } else { &self.flows.plain };
    let connection = self.node.refused(flows);
    self.replace(Current::new(transport, "Outbound", (connection, None)));
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {
        self.current.replace(None);
        self.connections = 0;
      },
      | "connect" => self.connect(&pick(picks, "transport"), &pick(picks, "role")),
      | "refuseSession" | "mutantTakeRefusedSession" => self.refuse_session(&pick(picks, "role")),
      | "refuseConnection" => self.refuse_connection(&pick(picks, "transport")),
      | "mutantCompleteUnopened" => self.refuse_connection("Plain"),
      | "send" => self.on_current(|current| {
        assert!(current.connection.input.offer(b"s"), "the connection cancels its input");
      }),
      | "receive" | "mutantLoseMessage" => self.on_current(|current| current.peer().send(b"r")),
      | "finish" | "mutantCloseOnFinish" | "mutantHalfCloseInbound" | "mutantShowTlsFinish" => {
        self.on_current(|current| {
          current.connection.input.complete();
          current.input_ended = true;
        });
      },
      | "failInput" | "mutantFailAsEnd" => self.on_current(|current| {
        current.connection.input.fail("failure of the walk");
        current.input_ended = true;
      }),
      | "cancel" | "mutantCloseOnCancel" => self.on_current(|current| {
        current.connection.output.cancel();
        current.output_cancelled = true;
      }),
      | "peerFinish" | "mutantCloseOnPeerEnd" => self.on_current(|current| {
        current.peer().finish();
        current.peer_ended = true;
      }),
      | "peerCloseNotify" | "mutantIgnoreCloseNotify" => self.on_current(|current| {
        current.peer().close_notify();
        current.peer_ended = true;
      }),
      | "peerReset" | "mutantResetAsEnd" => self.on_current(|current| {
        let peer = current.peer.take().expect("a peer");
        current.received_before_reset = peer.len() - current.greeting;
        peer.reset();
      }),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    observe(self.current.borrow().as_ref(), self.connections)
  }

  /// The effects of an action arrive on other threads.
  fn watch(&self) -> Option<Watch> {
    let (current, connections) = (Rc::clone(&self.current), self.connections);
    Some(Watch::new(move || observe(current.borrow().as_ref(), connections), patience()))
  }
}

/// The walks of a replay, and of the replay of a mutant.
const WALKS: usize = 60;
const BROKEN_WALKS: usize = 10;

fn config(step: &str, walks: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_stream_connection {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/interface/remote_stream_connection_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(walks),
      max_steps: Some(14),
      seed: "0x2802".to_owned(),
    },
  }
}

/// Runs `replay` on both adaptors at the same time.
fn on_both(replay: impl Fn(Adaptor) + Sync) {
  thread::scope(|scope| {
    for adaptor in [Adaptor::Std, Adaptor::Tokio] {
      let replay = &replay;
      scope.spawn(move || replay(adaptor));
    }
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_stream_connection_matches_quint_spec() {
  let expected: BTreeSet<String> = [
    "cancel",
    "connect",
    "failInput",
    "finish",
    "init",
    "peerCloseNotify",
    "peerFinish",
    "peerReset",
    "receive",
    "refuseConnection",
    "refuseSession",
    "send",
  ]
  .map(str::to_owned)
  .into();
  on_both(|adaptor| {
    let (driver, log) = drive("step", Harness::new(adaptor));
    let outcome = if is_cache_mode() {
      replay_cached(driver, "remote_stream_connection_contract/step")
    } else {
      run_test(driver, config("step", WALKS))
    };
    assert_eq!(log.assert_followed(outcome), expected, "{adaptor:?}");
  });
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_stream_connection_rejects_each_mutant() {
  let ends: &[&str] = &["state.input", "state.output", "state.peer"];
  let rows: [(&str, &str, &[&str]); 11] = [
    ("mutantStepCloseOnFinish", "mutantCloseOnFinish", &["state.output"]),
    ("mutantStepHalfCloseInbound", "mutantHalfCloseInbound", &["state.output"]),
    ("mutantStepShowTlsFinish", "mutantShowTlsFinish", &["state.peer"]),
    ("mutantStepTakeRefusedSession", "mutantTakeRefusedSession", ends),
    ("mutantStepCompleteUnopened", "mutantCompleteUnopened", &["state.output"]),
    ("mutantStepFailAsEnd", "mutantFailAsEnd", &["state.peer"]),
    ("mutantStepResetAsEnd", "mutantResetAsEnd", &["state.output"]),
    ("mutantStepCloseOnPeerEnd", "mutantCloseOnPeerEnd", &["state.input"]),
    ("mutantStepCloseOnCancel", "mutantCloseOnCancel", &["state.input", "state.peer"]),
    ("mutantStepIgnoreCloseNotify", "mutantIgnoreCloseNotify", ends),
    ("mutantStepLoseMessage", "mutantLoseMessage", &["state.received"]),
  ];
  for (step, action, governed) in rows {
    on_both(|adaptor| {
      let (driver, log) = drive_broken_watched(step, Harness::new(adaptor), action, governed);
      let entry_id = format!("remote_stream_connection_contract/{step}");
      let outcome =
        if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step, BROKEN_WALKS)) };
      log.assert_rejected(outcome, BROKEN_WALKS, &[action], governed);
    });
  }
}
