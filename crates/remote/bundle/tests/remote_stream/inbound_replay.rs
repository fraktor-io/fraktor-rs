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

//! Replay of `crates/remote/kernel/specs/boundary/inbound_streams_boundary.qnt` on a real transport (#2802).

use std::{
  collections::BTreeSet,
  future::Future,
  net::{Ipv4Addr, TcpStream},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef, address::AddressFromUriString, supervision::ActorError,
};
use fraktor_remote_adaptor_std::RecordingFlightRecorder;
use fraktor_remote_domain::{association_state::RemoteUidState, framing::StreamId};
use fraktor_remote_kernel::kernel::{
  artery::{outbound::TimedAssociation, transport::TransportAssociation},
  control::UniqueAddress,
  flush::FlushedAssociation,
  serialization::artery::ActorSystemTerminatingAck,
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use tokio::sync::Semaphore;

use super::{
  super::remote_tls::{drive, drive_broken_watched, is_cache_mode, patience, replay_cached, Picks, Replayed, Watch},
  eventually,
  inbound_site::{InboundTold, Site, POISON},
  node::settings,
  outbound::wire,
  outbound_replay::Variant,
  reset, Adaptor, Node, Peer, Seen,
};

const STREAMS: [StreamId; 2] = [StreamId::Control, StreamId::Ordinary];
const COUNTED: &[u8] = b"counted";
/// A message of the driver. The spec does not know it.
const PROBE: &[u8] = b"probe";

fn picked_stream(picks: &Picks<'_>) -> usize {
  match picks.get::<Variant>("name").tag.as_str() {
    | "Control" => 0,
    | "Ordinary" => 1,
    | other => panic!("unknown stream `{other}`"),
  }
}

/// An association whose streams end when the walk says so.
struct Association {
  peer: UniqueAddress,
  hints: AtomicUsize,
  flush: Mutex<Option<ActorRef>>,
  ended: Semaphore,
}

impl TimedAssociation for Association {
  fn last_used_nanos(&self) -> u64 {
    0
  }

  fn uid_state(&self) -> RemoteUidState {
    RemoteUidState::UidKnown
  }

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }
}

impl FlushedAssociation for Association {
  fn send_termination_hint(&self, reply_to: &ActorRef) -> Result<u32, ActorError> {
    self.hints.fetch_add(1, Ordering::SeqCst);
    *self.flush.lock().expect("flush") = Some(reply_to.clone());
    Ok(1)
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    Some(self.peer.clone())
  }
}

impl TransportAssociation for Association {
  fn streams_completed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
    Box::pin(async { drop(self.ended.acquire().await) })
  }

  fn removed_after_quarantined(&self) {
    panic!("the association is in use");
  }
}

/// The transport of one walk, with the connections of its peer. The transport ends before the node under it.
struct Walk {
  /// `None` once the walk has dropped the transport.
  site: Option<Site>,
  told: Arc<InboundTold>,
  recorder: Arc<RecordingFlightRecorder>,
  association: Arc<Association>,
  connections: [Option<Arc<Peer>>; 2],
  is_done: Arc<AtomicBool>,
  node: Node,
}

impl Walk {
  fn new() -> Self {
    let node = Node::start(Adaptor::Std);
    let settings = settings(false, |values| {
      values.inbound_max_restarts = 1;
      values.inbound_restart_timeout = patience() * 100;
      values.shutdown_flush_timeout = patience() * 100;
      values.shutdown_streams_timeout = patience() * 100;
    });
    let site = Site::start(&node, settings, None, true);
    let association = Arc::new(Association {
      peer: UniqueAddress::new(AddressFromUriString::apply("pekko://remote@127.0.0.1:1"), 1),
      hints: AtomicUsize::new(0),
      flush: Mutex::new(None),
      ended: Semaphore::new(0),
    });
    let added = Arc::clone(&association) as Arc<dyn TransportAssociation>;
    site.transport.add_association(added).expect("a running transport");
    let (told, recorder) = (Arc::clone(&site.told), Arc::clone(&site.recorder));
    Self { site: Some(site), told, recorder, association, connections: [None, None], is_done: Arc::default(), node }
  }

  const fn site(&self) -> &Site {
    self.site.as_ref().expect("a transport")
  }

  fn open(&self, bytes: &[u8]) -> Peer {
    let peer = Peer::new(TcpStream::connect((Ipv4Addr::LOCALHOST, self.site().port)).expect("a connection"), None);
    peer.send(bytes);
    peer
  }

  fn connect(&mut self, stream: usize) {
    self.connections[stream] = Some(Arc::new(self.open(&wire(STREAMS[stream], &[COUNTED]))));
  }

  /// Sends a frame on the connection of `stream`.
  fn deliver(&self, stream: usize, message: &[u8]) {
    let connection = self.connections[stream].as_ref().expect("a connection");
    connection.send(&wire(STREAMS[stream], &[message])[5..]);
  }

  fn break_framing(&self) {
    let broken = self.open(b"GET / HTTP/1.1\r\n\r\n");
    eventually("a connection without the magic stays open", || broken.seen() != Seen::Nothing);
  }

  /// Fails `stream`, and waits until the code has done with it what it does.
  fn fail(&self, stream: usize) {
    let told = &self.told;
    let (restarts, may_restart) = (told.restarts().len(), told.terminations().is_empty() && !self.is_shutdown());
    self.deliver(stream, POISON);
    if !may_restart {
      return;
    }
    eventually("the stream does not fail", || told.restarts().len() > restarts || !told.terminations().is_empty());
    if told.restarts().len() > restarts {
      let probed = told.on(StreamId::Control).iter().filter(|message| *message == PROBE).count();
      let probes = Mutex::new(Vec::new());
      eventually("the streams do not run again", || {
        probes.lock().expect("probes").extend(self.site().probe(PROBE));
        told.on(StreamId::Control).iter().filter(|message| *message == PROBE).count() > probed
      });
      probes.into_inner().expect("probes").into_iter().for_each(reset);
    }
  }

  fn is_shutdown(&self) -> bool {
    self.association.hints.load(Ordering::SeqCst) > 0
  }

  fn shut_down(&self) {
    let (shutdown, done) = (self.site().transport.shutdown(), Arc::clone(&self.is_done));
    let finished = move |end: Result<(), ActorError>| {
      end.expect("the shutdown");
      done.store(true, Ordering::SeqCst);
    };
    shutdown.on_complete(finished, self.node.system().execution_context());
    eventually("the peer gets no hint", || self.association.flush.lock().expect("flush").is_some());
  }

  /// A later call ends at once, and does not ask the peer again.
  fn shut_down_again(&self) {
    self.node.block_on(async { self.site().transport.shutdown().await.expect("the second call") });
  }

  fn acknowledge(&self) {
    let flush = self.association.flush.lock().expect("flush").clone().expect("a hint");
    flush.tell(ActorSystemTerminatingAck::new(self.association.peer.clone()), self.node.system().dead_letters());
  }

  fn observer(&self) -> impl Fn() -> Value {
    let (told, association) = (Arc::clone(&self.told), Arc::clone(&self.association));
    let (recorder, is_done) = (Arc::clone(&self.recorder), Arc::clone(&self.is_done));
    let connections = self.connections.clone();
    move || {
      let stream = |index: usize| {
        let is_connected = connections[index].as_ref().is_some_and(|peer| peer.seen() == Seen::Nothing);
        let received = told.on(STREAMS[index]).iter().filter(|message| *message == COUNTED).count();
        json!({ "received": received, "isConnected": is_connected })
      };
      json!({ "state": {
        "control": stream(0),
        "ordinary": stream(1),
        "restarts": told.restarts().len(),
        "terminations": told.terminations().len(),
        "hints": association.hints.load(Ordering::SeqCst),
        "isBound": !recorder.events().iter().any(|event| event.starts_with("transport_stopped")),
        "isDone": is_done.load(Ordering::SeqCst),
      } })
    }
  }
}

impl Drop for Walk {
  fn drop(&mut self) {
    self.association.ended.add_permits(1);
    if self.site.is_none() {
      return;
    }
    if !self.is_shutdown() {
      self.shut_down();
    }
    self.acknowledge();
    eventually("the transport does not end", || self.is_done.load(Ordering::SeqCst));
  }
}

struct Harness {
  walk: Option<Walk>,
}

impl Harness {
  const fn new() -> Self {
    Self { walk: None }
  }

  const fn walk(&self) -> &Walk {
    self.walk.as_ref().expect("a walk")
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    if action == "init" {
      drop(self.walk.take());
      self.walk = Some(Walk::new());
      return;
    }
    let walk = self.walk.as_mut().expect("a walk");
    match action {
      | "connect" => walk.connect(picked_stream(picks)),
      | "deliver" => walk.deliver(picked_stream(picks), COUNTED),
      | "loseConnection" => drop(walk.connections[picked_stream(picks)].take()),
      | "breakFraming" | "mutantFailOnBrokenFraming" => walk.break_framing(),
      | "failStream" | "mutantRestartWithoutLimit" | "mutantRestartAfterShutdown" => walk.fail(picked_stream(picks)),
      | "beginShutdown" | "mutantAbortBeforeFlush" => walk.shut_down(),
      | "repeatShutdown" | "mutantFlushTwice" => walk.shut_down_again(),
      | "acknowledge" | "mutantUnbindBeforeStreams" => walk.acknowledge(),
      | "endAssociation" | "mutantKeepAddress" => walk.association.ended.add_permits(1),
      | "dropTransport" | "mutantDropKeepsConnections" | "mutantDropKeepsAddress" => drop(walk.site.take()),
      | "stayDropped" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    self.walk().observer()()
  }

  /// The messages and the ends arrive on other threads.
  fn watch(&self) -> Option<Watch> {
    Some(Watch::new(self.walk().observer(), patience()))
  }
}

/// The walks of a replay, and of the replay of a mutant.
const WALKS: usize = 40;
const BROKEN_WALKS: usize = 10;

fn config(step: &str, walks: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("inbound_streams {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/boundary/inbound_streams_boundary.qnt".into(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(walks),
      max_steps: Some(20),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn inbound_streams_match_quint_spec() {
  let expected: BTreeSet<String> = [
    "acknowledge",
    "beginShutdown",
    "breakFraming",
    "connect",
    "deliver",
    "dropTransport",
    "endAssociation",
    "failStream",
    "init",
    "loseConnection",
    "repeatShutdown",
    "stayDropped",
  ]
  .map(str::to_owned)
  .into();
  let (driver, log) = drive("step", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "inbound_streams_boundary/step")
  } else {
    run_test(driver, config("step", WALKS))
  };
  assert_eq!(log.assert_followed(outcome), expected);
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn inbound_streams_reject_each_mutant() {
  let connections: &[&str] = &["state.control.isConnected", "state.ordinary.isConnected"];
  let restarts: &[&str] = &["state.restarts", "state.control.isConnected", "state.ordinary.isConnected"];
  let limit: &[&str] =
    &["state.restarts", "state.terminations", "state.control.isConnected", "state.ordinary.isConnected"];
  let rows: [(&str, &str, &[&str]); 9] = [
    ("mutantStepFailOnBrokenFraming", "mutantFailOnBrokenFraming", restarts),
    ("mutantStepRestartWithoutLimit", "mutantRestartWithoutLimit", limit),
    ("mutantStepRestartAfterShutdown", "mutantRestartAfterShutdown", restarts),
    ("mutantStepAbortBeforeFlush", "mutantAbortBeforeFlush", connections),
    ("mutantStepFlushTwice", "mutantFlushTwice", &["state.hints"]),
    ("mutantStepUnbindBeforeStreams", "mutantUnbindBeforeStreams", &["state.isBound"]),
    ("mutantStepKeepAddress", "mutantKeepAddress", &["state.isBound"]),
    ("mutantStepDropKeepsConnections", "mutantDropKeepsConnections", connections),
    ("mutantStepDropKeepsAddress", "mutantDropKeepsAddress", &["state.isBound"]),
  ];
  for (step, action, governed) in rows {
    let (driver, log) = drive_broken_watched(step, Harness::new(), action, governed);
    let entry_id = format!("inbound_streams_boundary/{step}");
    let outcome =
      if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step, BROKEN_WALKS)) };
    log.assert_rejected(outcome, BROKEN_WALKS, &[action], governed);
  }
}
