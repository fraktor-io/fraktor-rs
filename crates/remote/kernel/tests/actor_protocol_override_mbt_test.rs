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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/actor_protocol_override_contract.qnt` (#2109)
//! against `ActorSystem` (`BootstrapSetup::with_protocol`) and `ArterySettings`
//! (`with_protocol`, `with_accept_protocol_names`, `accepts_protocol`).

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::panic::{self, catch_unwind, AssertUnwindSafe};
use std::slice;
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup},
  },
  executor::ShardBoundary,
  message::Envelope,
  sync::Arc as KernelArc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  association::{AssociationRegistry, HandshakeInboundOutcome},
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::HandshakeTransportSettings,
};
use fraktor_remote_kernel_domain::{
  association_state::{InboundDeliveryDecision, UidRegistrationDecision},
  framing::StreamId,
  handshake::HandshakePhase,
};
use serde::Deserialize;
use serde_json::{json, Value};
use support::{call, load, mismatch};

struct ReplayHost;

static HOST: ReplayHost = ReplayHost;

impl ExecutionHost for ReplayHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for ReplayHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("protocol override replay schedules no ask deadline")
  }
}

define_execution_host!(HOST, deadlines);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct State {
  bootstrap_override: String,
  system_protocol: String,
  artery: Value,
  exchange: Value,
}

fn parse_protocol(token: &str) -> ActorProtocol {
  match token {
    | "FRAKTOR" => ActorProtocol::Fraktor,
    | "PEKKO" => ActorProtocol::Pekko,
    | other => panic!("unexpected protocol constant {other}"),
  }
}

fn parse_protocol_list(token: &str) -> Vec<ActorProtocol> {
  let inner = token
    .strip_prefix("List(")
    .and_then(|rest| rest.strip_suffix(')'))
    .unwrap_or_else(|| panic!("expected List(...), got {token}"));
  if inner.trim().is_empty() {
    return Vec::new();
  }
  inner.split(',').map(|item| parse_protocol(item.trim())).collect()
}

fn artery_value(settings: &ArterySettings) -> Value {
  let accepted: Vec<&str> = settings.accept_protocol_names().iter().map(|p| p.as_str()).collect();
  assert!(
    settings.accepts_protocol("fraktor") == accepted.contains(&"fraktor"),
    "accepts_protocol(fraktor) must agree with accept_protocol_names"
  );
  assert!(
    settings.accepts_protocol("pekko") == accepted.contains(&"pekko"),
    "accepts_protocol(pekko) must agree with accept_protocol_names"
  );
  let from_strings = ArterySettings::default().with_accept_protocol_name_strings(&accepted);
  assert_eq!(from_strings.accept_protocol_names(), settings.accept_protocol_names());
  assert_handshake_admission_matches(settings, &accepted);
  json!({
    "tag": "Valid",
    "value": {
      "protocol": settings.protocol().as_str(),
      "accepted": accepted,
    }
  })
}

fn handshake_req(from_protocol: &str, to_protocol: &str, uid: u64) -> HandshakeReq {
  let peer = UniqueAddress::new(Address::with_host_port(from_protocol, "peer", "127.0.0.1", 2551), uid);
  let target = Address::with_host_port(to_protocol, "local", "127.0.0.1", 2552);
  HandshakeReq::new(peer, target)
}

fn assert_handshake_admission_matches(settings: &ArterySettings, accepted: &[&str]) {
  let local = UniqueAddress::new(Address::with_host_port(settings.protocol().as_str(), "local", "127.0.0.1", 2552), 99);
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let mut registry: AssociationRegistry<()> = AssociationRegistry::new(local, hs).with_artery_settings(settings);
  let fraktor_outcome = registry.receive_handshake_req(&handshake_req("fraktor", "fraktor", 101), 0);
  assert_eq!(
    matches!(fraktor_outcome, HandshakeInboundOutcome::AcceptedRequest { .. }),
    accepted.contains(&"fraktor"),
    "fraktor handshake admission must follow accept_protocol_names"
  );
  let pekko_outcome = registry.receive_handshake_req(&handshake_req("pekko", "pekko", 102), 1);
  assert_eq!(
    matches!(pekko_outcome, HandshakeInboundOutcome::AcceptedRequest { .. }),
    accepted.contains(&"pekko"),
    "pekko handshake admission must follow accept_protocol_names"
  );
  let akka_outcome = registry.receive_handshake_req(&handshake_req("akka", "akka", 103), 2);
  assert_eq!(akka_outcome, HandshakeInboundOutcome::DeniedUnknownLocalAddress);
}

struct NoOpTestBoundary;

impl ShardBoundary for NoOpTestBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

fn system_protocol_for(override_protocol: Option<ActorProtocol>) -> String {
  let setup = match override_protocol {
    | Some(protocol) => ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_protocol(protocol)),
    | None => ActorSystemSetup::empty(),
  };
  let boundary: KernelArc<dyn ShardBoundary> = KernelArc::from(Box::new(NoOpTestBoundary) as Box<dyn ShardBoundary>);
  let system = ActorSystem::with_setup("ProtocolOverrideMbt", boundary, setup);
  let guardian = system.guardian();
  let protocol = guardian.path().root().address().protocol().to_owned();
  drop(system.terminate());
  protocol
}

struct ActiveExchange {
  reg_a: AssociationRegistry<&'static str>,
  canonical: ActorProtocol,
  next_nanos: u64,
}

impl ActiveExchange {
  fn send_outbound_alias(&mut self, alias: ActorProtocol) -> Value {
    let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
    let alias_addr = Address::with_host_port(alias.as_str(), "peerB", "127.0.0.1", 2552);
    let dispatch = self.reg_a.send(alias_addr, "alias-follow-up", self.next_nanos);
    let after_timeout = self.next_nanos + hs.timeout.as_nanos() as u64 + 1_000_000_000;
    let tick = self.reg_a.on_tick(after_timeout);
    self.next_nanos = after_timeout + 1;
    let flushed = dispatch.handshake_req().is_none() && dispatch.delivered() == ["alias-follow-up"];
    let orphaned =
      self.reg_a.association(2).is_some() || !tick.timed_out().is_empty() || !tick.dead_letters().is_empty();
    json!({
      "tag": "Completed",
      "value": {
        "dialed": alias.as_str(),
        "canonical": self.canonical.as_str(),
        "flushed": flushed,
        "orphaned": orphaned,
      }
    })
  }
}

fn run_real_alias_exchange(
  settings: &ArterySettings,
  dialed: ActorProtocol,
  canonical: ActorProtocol,
) -> (Value, Option<ActiveExchange>) {
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let peer_a_local =
    UniqueAddress::new(Address::with_host_port(settings.protocol().as_str(), "peerA", "127.0.0.1", 2551), 101);
  let peer_b_local = UniqueAddress::new(Address::with_host_port(canonical.as_str(), "peerB", "127.0.0.1", 2552), 202);
  let dialed_addr = Address::with_host_port(dialed.as_str(), "peerB", "127.0.0.1", 2552);
  let mut reg_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(peer_a_local.clone(), hs).with_artery_settings(settings);
  let mut reg_b: AssociationRegistry<&'static str> =
    AssociationRegistry::new(peer_b_local.clone(), hs).with_artery_settings(settings);

  let first = reg_a.send(dialed_addr.clone(), "payload", 0);
  let req = first.handshake_req().expect("initial send must emit HandshakeReq").clone();
  let reply = match reg_b.receive_handshake_req(&req, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | HandshakeInboundOutcome::DeniedUnknownLocalAddress => {
      return (
        json!({
          "tag": "Denied",
          "value": { "dialed": dialed.as_str(), "canonical": canonical.as_str() }
        }),
        None,
      );
    },
    | other => panic!("unexpected responder outcome: {other:?}"),
  };
  assert_eq!(reply.from(), &peer_b_local);

  let flushed = match reg_a.receive_handshake_rsp(&reply, 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | HandshakeInboundOutcome::DeniedUnknownLocalAddress => {
      return (
        json!({
          "tag": "Denied",
          "value": { "dialed": dialed.as_str(), "canonical": canonical.as_str() }
        }),
        None,
      );
    },
    | other => panic!("unexpected initiator outcome: {other:?}"),
  };
  let after_timeout = hs.timeout.as_nanos() as u64 + 1_000_000_000;
  let tick = reg_a.on_tick(after_timeout);
  let orphaned = !tick.timed_out().is_empty() || !tick.dead_letters().is_empty() || reg_a.association(2).is_some();
  let flushed_ok = flushed == vec!["payload"];
  let active = if flushed_ok && !orphaned {
    let next = reg_a.send(dialed_addr, "follow-up", after_timeout + 1);
    assert!(next.handshake_req().is_none() && next.delivered() == ["follow-up"]);
    let b_assoc = reg_b.association_by_address(peer_a_local.address()).expect("B knows A").id();
    assert_eq!(reg_b.evaluate_inbound(b_assoc, peer_a_local.uid()), InboundDeliveryDecision::Deliver);
    Some(ActiveExchange { reg_a, canonical, next_nanos: after_timeout + 2 })
  } else {
    None
  };
  (
    json!({
      "tag": "Completed",
      "value": {
        "dialed": dialed.as_str(),
        "canonical": canonical.as_str(),
        "flushed": flushed_ok,
        "orphaned": orphaned,
      }
    }),
    active,
  )
}

struct Harness {
  bootstrap_override: Option<ActorProtocol>,
  system_protocol: String,
  artery: Option<ArterySettings>,
  exchange: Value,
  active_exchange: Option<ActiveExchange>,
}

impl Harness {
  fn new() -> Self {
    Self {
      bootstrap_override: None,
      system_protocol: system_protocol_for(None),
      artery: Some(ArterySettings::default()),
      exchange: json!({ "tag": "Idle", "value": { "#tup": [] } }),
      active_exchange: None,
    }
  }

  fn snapshot(&self) -> State {
    let artery = match &self.artery {
      | Some(settings) => artery_value(settings),
      | None => json!({ "tag": "EmptyRejected", "value": { "#tup": [] } }),
    };
    State {
      bootstrap_override: self.bootstrap_override.map_or_else(String::new, |p| p.as_str().to_owned()),
      system_protocol: self.system_protocol.clone(),
      artery,
      exchange: self.exchange.clone(),
    }
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" | "initWith" => *self = Self::new(),
      | "setBootstrapProtocol" => {
        let protocol = parse_protocol(args[0]);
        self.bootstrap_override = Some(protocol);
        self.system_protocol = system_protocol_for(Some(protocol));
      },
      | "setArteryProtocol" | "setArteryProtocolWith" => {
        let protocol = parse_protocol(args[0]);
        if let Some(settings) = self.artery.take() {
          self.artery = Some(settings.with_protocol(protocol));
        }
      },
      | "setArteryAccepted" | "setArteryAcceptedWith" => {
        let protocols = parse_protocol_list(args[0]);
        if let Some(settings) = self.artery.take() {
          match catch_unwind(AssertUnwindSafe(move || settings.with_accept_protocol_names(&protocols))) {
            | Ok(updated) => self.artery = Some(updated),
            | Err(payload) => {
              let msg = payload
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_else(|| (*payload.downcast_ref::<&str>().expect("panic str")).to_owned());
              assert_eq!(msg, "accept-protocol-names must not be empty");
              self.artery = None;
              self.active_exchange = None;
            },
          }
        }
      },
      | "exchangeHandshake" | "exchangeHandshakeWith" => {
        let dialed = parse_protocol(args[0]);
        let canonical = parse_protocol(args[1]);
        let (exchange, active) = match &self.artery {
          | Some(settings) => run_real_alias_exchange(settings, dialed, canonical),
          | None => (json!({ "tag": "Idle", "value": { "#tup": [] } }), None),
        };
        self.exchange = exchange;
        self.active_exchange = active;
      },
      | "sendOutboundAlias" | "sendOutboundAliasWith" => {
        let alias = parse_protocol(args[0]);
        self.exchange = match (&self.artery, &mut self.active_exchange) {
          | (Some(_), Some(active)) => active.send_outbound_alias(alias),
          | (None, _) => json!({ "tag": "Idle", "value": { "#tup": [] } }),
          | (Some(_), None) => self.exchange.clone(),
        };
      },
      | other => panic!("unexpected Quint action {other}"),
    }
    self.snapshot()
  }
}

#[test]
fn actor_protocol_override_replay() {
  for (run, rows) in load::<State>(include_str!("actor_protocol_override_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn actor_protocol_override_reject_mutants() {
  let traces = load::<State>(include_str!("actor_protocol_override_default_is_pekko_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugDefaultIsPekkoTest"], |action| harness.apply(action))
    .expect("defaulting to pekko must diverge from real fraktor default");
  assert_eq!((diff.step, diff.action.as_str()), (0, "initWith(false)"));
  assert_eq!(diff.actual.system_protocol, "fraktor");
  assert_eq!(diff.expected.system_protocol, "pekko");

  let traces = load::<State>(include_str!("actor_protocol_override_stale_accepted_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugArteryProtocolKeepsStaleAcceptedTest"], |action| harness.apply(action))
    .expect("stale accept-protocol-names after with_protocol(Pekko) must diverge");
  assert_eq!((diff.step, diff.action.as_str()), (1, "setArteryProtocolWith(PEKKO, false)"));
  assert_eq!(diff.actual.artery, json!({ "tag": "Valid", "value": { "protocol": "pekko", "accepted": ["pekko"] } }));
  assert_eq!(
    diff.expected.artery,
    json!({ "tag": "Valid", "value": { "protocol": "pekko", "accepted": ["fraktor"] } })
  );

  let traces = load::<State>(include_str!("actor_protocol_override_accept_empty_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugAcceptEmptyProtocolsTest"], |action| harness.apply(action))
    .expect("accepting an empty protocol list must diverge");
  assert_eq!((diff.step, diff.action.as_str()), (1, "setArteryAcceptedWith(List(), false)"));
  assert_eq!(diff.actual.artery, json!({ "tag": "EmptyRejected", "value": { "#tup": [] } }));
  assert_eq!(diff.expected.artery, json!({ "tag": "Valid", "value": { "protocol": "fraktor", "accepted": [] } }));

  let traces = load::<State>(include_str!("actor_protocol_override_uncorrelated_canonical_rsp_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugUncorrelatedCanonicalResponseTest"], |action| harness.apply(action))
    .expect("uncorrelated canonical HandshakeRsp must diverge from alias correlation");
  assert_eq!((diff.step, diff.action.as_str()), (2, "exchangeHandshakeWith(PEKKO, FRAKTOR, false)"));
  assert_eq!(
    diff.actual.exchange,
    json!({
      "tag": "Completed",
      "value": { "dialed": "pekko", "canonical": "fraktor", "flushed": true, "orphaned": false }
    })
  );
  assert_eq!(
    diff.expected.exchange,
    json!({
      "tag": "Completed",
      "value": { "dialed": "pekko", "canonical": "fraktor", "flushed": false, "orphaned": true }
    })
  );

  let traces = load::<State>(include_str!("actor_protocol_override_reject_outbound_alias_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&traces["bugRejectOutboundAliasOnEstablishedTest"], |action| harness.apply(action))
    .expect("rejecting outbound alias on established association must diverge");
  assert_eq!((diff.step, diff.action.as_str()), (2, "sendOutboundAliasWith(PEKKO, false)"));
  assert_eq!(
    diff.actual.exchange,
    json!({
      "tag": "Completed",
      "value": { "dialed": "pekko", "canonical": "fraktor", "flushed": true, "orphaned": false }
    })
  );
  assert_eq!(
    diff.expected.exchange,
    json!({
      "tag": "Completed",
      "value": { "dialed": "pekko", "canonical": "fraktor", "flushed": false, "orphaned": true }
    })
  );
}

#[test]
fn default_protocol_is_fraktor_and_supports_pekko_override_and_dual_accept() {
  let defaults = ArterySettings::default();
  assert_eq!(defaults.protocol(), ActorProtocol::Fraktor);
  assert_eq!(defaults.accept_protocol_names(), &[ActorProtocol::Fraktor]);
  assert!(defaults.accepts_protocol("fraktor"));
  assert!(!defaults.accepts_protocol("pekko"));

  let pekko = ArterySettings::default().with_protocol(ActorProtocol::Pekko);
  assert_eq!(pekko.protocol(), ActorProtocol::Pekko);
  assert_eq!(pekko.accept_protocol_names(), &[ActorProtocol::Pekko]);
  assert!(pekko.accepts_protocol("pekko"));
  assert!(!pekko.accepts_protocol("fraktor"));

  let dual = ArterySettings::default().with_accept_protocol_names(&[
    ActorProtocol::Fraktor,
    ActorProtocol::Pekko,
    ActorProtocol::Fraktor,
  ]);
  assert_eq!(dual.protocol(), ActorProtocol::Fraktor);
  assert_eq!(dual.accept_protocol_names(), &[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
  assert!(dual.accepts_protocol("fraktor"));
  assert!(dual.accepts_protocol("pekko"));
  assert!(!dual.accepts_protocol("akka"));

  let dual_pekko = dual.with_protocol(ActorProtocol::Pekko);
  assert_eq!(dual_pekko.protocol(), ActorProtocol::Pekko);
  assert_eq!(dual_pekko.accept_protocol_names(), &[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
}

#[test]
#[should_panic(expected = "accept-protocol-names must not be empty")]
fn reject_empty_accept_protocol_names() {
  let _settings = ArterySettings::default().with_accept_protocol_names(&[]);
}

#[test]
#[should_panic(expected = "unsupported actor protocol name [akka]")]
fn reject_unsupported_accept_protocol_name_string() {
  let _settings = ArterySettings::default().with_accept_protocol_name_strings(&["akka"]);
}

#[test]
fn association_registry_enforces_default_pekko_only_and_dual_protocol_policies() {
  let local = UniqueAddress::new(Address::with_host_port("fraktor", "local", "127.0.0.1", 2552), 99);
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);

  let mut default_reg: AssociationRegistry<()> =
    AssociationRegistry::new(local.clone(), hs).with_artery_settings(&ArterySettings::default());
  assert!(matches!(
    default_reg.receive_handshake_req(&handshake_req("fraktor", "fraktor", 11), 0),
    HandshakeInboundOutcome::AcceptedRequest { .. }
  ));
  assert_eq!(
    default_reg.receive_handshake_req(&handshake_req("pekko", "pekko", 12), 1),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress
  );
  assert_eq!(
    default_reg.receive_handshake_req(&handshake_req("pekko", "fraktor", 13), 2),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress
  );

  let pekko_only = ArterySettings::default().with_accept_protocol_names(&[ActorProtocol::Pekko]);
  let mut pekko_reg: AssociationRegistry<()> =
    AssociationRegistry::new(local.clone(), hs).with_artery_settings(&pekko_only);
  assert!(matches!(
    pekko_reg.receive_handshake_req(&handshake_req("pekko", "pekko", 21), 0),
    HandshakeInboundOutcome::AcceptedRequest { .. }
  ));
  assert_eq!(
    pekko_reg.receive_handshake_req(&handshake_req("fraktor", "fraktor", 22), 1),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress
  );
  assert_eq!(
    pekko_reg.receive_handshake_req(&handshake_req("fraktor", "pekko", 23), 2),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress
  );

  let dual = ArterySettings::default().with_accept_protocol_names(&[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
  let mut dual_reg: AssociationRegistry<()> = AssociationRegistry::new(local, hs).with_artery_settings(&dual);
  assert!(matches!(
    dual_reg.receive_handshake_req(&handshake_req("fraktor", "fraktor", 31), 0),
    HandshakeInboundOutcome::AcceptedRequest { .. }
  ));
  assert!(matches!(
    dual_reg.receive_handshake_req(&handshake_req("pekko", "pekko", 32), 1),
    HandshakeInboundOutcome::AcceptedRequest { .. }
  ));
  assert_eq!(
    dual_reg.receive_handshake_req(&handshake_req("akka", "akka", 33), 2),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress
  );
  let self_alias = HandshakeReq::new(
    UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2552), 99),
    Address::with_host_port("pekko", "local", "127.0.0.1", 2552),
  );
  assert!(matches!(
    dual_reg.receive_handshake_req(&self_alias, 3),
    HandshakeInboundOutcome::Rejected { completion, quarantined_notice: None }
      if completion.registration() == UidRegistrationDecision::RejectedSelfAddress
  ));
}

fn assert_complete_alias_exchange(
  initiator_local: UniqueAddress,
  initiator_settings: &ArterySettings,
  responder_local: UniqueAddress,
  responder_settings: &ArterySettings,
  dialed_remote: Address,
) {
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let mut reg_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(initiator_local.clone(), hs).with_artery_settings(initiator_settings);
  let mut reg_b: AssociationRegistry<&'static str> =
    AssociationRegistry::new(responder_local.clone(), hs).with_artery_settings(responder_settings);

  let first = reg_a.send(dialed_remote.clone(), "queued-1", 0);
  assert!(first.delivered().is_empty());
  let second = reg_a.send(dialed_remote.clone(), "queued-2", 1);
  assert_eq!(second.association_id(), first.association_id());
  let req = first.handshake_req().expect("initial send must emit HandshakeReq").clone();

  let reply = match reg_b.receive_handshake_req(&req, 2) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest, got {other:?}"),
  };
  assert_eq!(reply.from(), &responder_local);

  let flushed = match reg_a.receive_handshake_rsp(&reply, 3) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse, got {other:?}"),
  };
  assert_eq!(flushed, vec!["queued-1", "queued-2"]);
  assert_eq!(reg_a.association(first.association_id()).map(|a| a.phase()), Some(HandshakePhase::Completed));
  assert_eq!(reg_a.association(first.association_id()).and_then(|a| a.peer_uid()), Some(responder_local.uid()));
  assert!(reg_a.association(2).is_none(), "no duplicate association may be created");
  assert_eq!(reg_a.association_by_address(&dialed_remote).map(|a| a.id()), Some(first.association_id()));
  assert_eq!(reg_a.association_by_address(responder_local.address()).map(|a| a.id()), Some(first.association_id()));

  let tick = reg_a.on_tick(hs.timeout.as_nanos() as u64 + 1_000_000_000);
  assert!(tick.timed_out().is_empty() && tick.dead_letters().is_empty() && tick.retry_requests().is_empty());

  let via_alias = reg_a.send(dialed_remote, "after-alias", 10);
  assert!(via_alias.handshake_req().is_none() && via_alias.delivered() == ["after-alias"]);
  let via_canonical = reg_a.send(responder_local.address().clone(), "after-canonical", 11);
  assert!(via_canonical.handshake_req().is_none() && via_canonical.delivered() == ["after-canonical"]);

  let b_assoc = reg_b.association_by_address(initiator_local.address()).expect("B knows A").id();
  assert_eq!(reg_b.evaluate_inbound(b_assoc, initiator_local.uid()), InboundDeliveryDecision::Deliver);
  assert_eq!(reg_a.evaluate_inbound(first.association_id(), responder_local.uid()), InboundDeliveryDecision::Deliver);
}

#[test]
fn dual_protocol_alias_handshake_flushes_queue_without_timeout_or_duplicate() {
  let dual = ArterySettings::default().with_accept_protocol_names(&[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
  let dual_pekko = dual.clone().with_protocol(ActorProtocol::Pekko);
  let fraktor_a = UniqueAddress::new(Address::with_host_port("fraktor", "sysA", "127.0.0.1", 2551), 101);
  let pekko_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "127.0.0.1", 2551), 102);
  let fraktor_b = UniqueAddress::new(Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552), 202);
  let pekko_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "127.0.0.1", 2552), 203);

  assert_complete_alias_exchange(pekko_a, &dual_pekko, fraktor_b.clone(), &dual, pekko_b.address().clone());
  assert_complete_alias_exchange(fraktor_a.clone(), &dual, fraktor_b.clone(), &dual, pekko_b.address().clone());
  assert_complete_alias_exchange(
    fraktor_a.clone(),
    &ArterySettings::default(),
    fraktor_b.clone(),
    &dual,
    pekko_b.address().clone(),
  );
  assert_complete_alias_exchange(fraktor_a, &dual, pekko_b, &dual_pekko, fraktor_b.address().clone());
}

#[test]
fn alias_handshake_simultaneous_open_and_established_send_reuse_association() {
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let dual = ArterySettings::default().with_accept_protocol_names(&[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
  let fraktor_a = UniqueAddress::new(Address::with_host_port("fraktor", "sysA", "127.0.0.1", 2551), 101);
  let fraktor_b = UniqueAddress::new(Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552), 202);
  let pekko_b = Address::with_host_port("pekko", "sysB", "127.0.0.1", 2552);

  let mut reg_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a.clone(), hs).with_artery_settings(&dual);
  let pending = reg_a.send(pekko_b.clone(), "sim-open", 0);
  let req_from_b = HandshakeReq::new(fraktor_b, fraktor_a.address().clone());
  let flushed = match reg_a.receive_handshake_req(&req_from_b, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { flushed, .. } => flushed,
    | other => panic!("expected AcceptedRequest, got {other:?}"),
  };
  assert_eq!(flushed, vec!["sim-open"]);
  assert!(reg_a.association(2).is_none());
  assert_eq!(reg_a.association(pending.association_id()).map(|a| a.phase()), Some(HandshakePhase::Completed));

  let mut reg_a2: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a, hs).with_artery_settings(&dual);
  assert!(matches!(reg_a2.receive_handshake_req(&req_from_b, 0), HandshakeInboundOutcome::AcceptedRequest { .. }));
  let reused = reg_a2.send(pekko_b, "reused", 1);
  assert_eq!(reused.association_id(), 1);
  assert_eq!(reused.delivered(), &["reused"]);
  assert!(reg_a2.association(2).is_none());
}

#[test]
fn alias_correlation_isolates_endpoints_unaccepted_protocols_and_uid_collisions() {
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let dual = ArterySettings::default().with_accept_protocol_names(&[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
  let fraktor_a = UniqueAddress::new(Address::with_host_port("fraktor", "sysA", "127.0.0.1", 2551), 101);
  let fraktor_b = UniqueAddress::new(Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552), 202);
  let mut reg: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a.clone(), hs).with_artery_settings(&dual);

  let other_sys = reg.send(Address::with_host_port("pekko", "other", "127.0.0.1", 2552), "m-sys", 0);
  let other_host = reg.send(Address::with_host_port("pekko", "sysB", "127.0.0.2", 2552), "m-host", 1);
  let other_port = reg.send(Address::with_host_port("pekko", "sysB", "127.0.0.1", 2553), "m-port", 2);
  let unrelated_proto = reg.send(Address::with_host_port("akka", "sysB", "127.0.0.1", 2552), "m-akka", 3);

  let rsp = HandshakeRsp::new(fraktor_b.clone());
  let flushed = match reg.receive_handshake_rsp(&rsp, 4) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse, got {other:?}"),
  };
  assert!(flushed.is_empty(), "unrelated associations must never be flushed");
  for id in [
    other_sys.association_id(),
    other_host.association_id(),
    other_port.association_id(),
    unrelated_proto.association_id(),
  ] {
    assert_eq!(reg.association(id).map(|a| a.phase()), Some(HandshakePhase::Waiting));
  }

  assert_eq!(
    reg.receive_handshake_rsp(
      &HandshakeRsp::new(UniqueAddress::new(Address::with_host_port("akka", "sysB", "127.0.0.1", 2552), 303)),
      5
    ),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress
  );
  assert!(matches!(
    reg.receive_handshake_rsp(&HandshakeRsp::new(UniqueAddress::new(Address::with_host_port("pekko", "sysA", "127.0.0.1", 2551), 101)), 6),
    HandshakeInboundOutcome::Rejected { completion, quarantined_notice: None }
      if completion.registration() == UidRegistrationDecision::RejectedSelfAddress
  ));

  let mut strict_pekko: AssociationRegistry<&'static str> =
    AssociationRegistry::new(UniqueAddress::new(Address::with_host_port("pekko", "sysA", "127.0.0.1", 2551), 101), hs);
  let strict_pending = strict_pekko.send(Address::with_host_port("pekko", "sysB", "127.0.0.1", 2552), "strict", 0);
  assert_eq!(strict_pekko.receive_handshake_rsp(&rsp, 1), HandshakeInboundOutcome::DeniedUnknownLocalAddress);
  assert_eq!(
    strict_pekko.association(strict_pending.association_id()).map(|a| a.phase()),
    Some(HandshakePhase::Waiting)
  );

  let mut collision_reg: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a, hs).with_artery_settings(&dual);
  let peer_c = UniqueAddress::new(Address::with_host_port("pekko", "sysC", "127.0.0.1", 2553), 202);
  assert!(matches!(
    collision_reg.receive_handshake_rsp(&HandshakeRsp::new(peer_c), 0),
    HandshakeInboundOutcome::AcceptedResponse { .. }
  ));
  let pending_b = collision_reg.send(Address::with_host_port("pekko", "sysB", "127.0.0.1", 2552), "colliding", 1);
  assert!(matches!(
    collision_reg.receive_handshake_rsp(&rsp, 2),
    HandshakeInboundOutcome::Rejected { completion, quarantined_notice }
      if matches!(completion.registration(), UidRegistrationDecision::Collision { .. })
        && quarantined_notice.as_ref().is_some_and(|q| q.to() == &fraktor_b)
  ));
  assert_eq!(collision_reg.association(pending_b.association_id()).map(|a| a.phase()), Some(HandshakePhase::Waiting));
  assert!(collision_reg.association_by_address(fraktor_b.address()).is_none());
}

#[test]
fn fraktor_only_initiator_reuses_established_and_pending_associations_for_outbound_alias() {
  let hs = HandshakeTransportSettings::DEFAULT.lane(StreamId::Control);
  let fraktor_only = ArterySettings::default();
  let dual = ArterySettings::default().with_accept_protocol_names(&[ActorProtocol::Fraktor, ActorProtocol::Pekko]);
  let fraktor_a = UniqueAddress::new(Address::with_host_port("fraktor", "sysA", "127.0.0.1", 2551), 101);
  let fraktor_b = UniqueAddress::new(Address::with_host_port("fraktor", "sysB", "127.0.0.1", 2552), 202);
  let pekko_b = Address::with_host_port("pekko", "sysB", "127.0.0.1", 2552);
  let timeout_nanos = hs.timeout.as_nanos() as u64 + 1_000_000_000;

  // Canonical-first (completed) -> outbound alias on Fraktor-only initiator.
  let mut reg_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a.clone(), hs).with_artery_settings(&fraktor_only);
  let mut reg_b: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_b.clone(), hs).with_artery_settings(&dual);
  let first = reg_a.send(fraktor_b.address().clone(), "canonical-1", 0);
  let req = first.handshake_req().expect("initial canonical HandshakeReq").clone();
  let reply = match reg_b.receive_handshake_req(&req, 1) {
    | HandshakeInboundOutcome::AcceptedRequest { reply, .. } => reply,
    | other => panic!("expected AcceptedRequest, got {other:?}"),
  };
  let flushed = match reg_a.receive_handshake_rsp(&reply, 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse, got {other:?}"),
  };
  assert_eq!(flushed, vec!["canonical-1"]);
  let alias_send = reg_a.send(pekko_b.clone(), "alias-2", 3);
  assert_eq!(alias_send.association_id(), first.association_id());
  assert!(alias_send.handshake_req().is_none() && alias_send.delivered() == ["alias-2"]);
  assert!(reg_a.association(2).is_none(), "outbound alias must reuse established association");
  assert!(reg_a.on_tick(timeout_nanos).timed_out().is_empty());
  assert_eq!(
    reg_a.receive_handshake_req(
      &HandshakeReq::new(
        UniqueAddress::new(pekko_b.clone(), 202),
        Address::with_host_port("pekko", "sysA", "127.0.0.1", 2551),
      ),
      timeout_nanos + 1,
    ),
    HandshakeInboundOutcome::DeniedUnknownLocalAddress,
    "inbound pekko handshake admission must remain denied on Fraktor-only initiator"
  );
  // Unknown protocol must not alias onto established fraktor association.
  let unknown = reg_a.send(Address::with_host_port("akka", "sysB", "127.0.0.1", 2552), "akka-msg", timeout_nanos + 2);
  assert_eq!(unknown.association_id(), 2);

  // Canonical-first (pending) -> outbound alias -> canonical HandshakeRsp flushes both.
  let mut pending_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a.clone(), hs).with_artery_settings(&fraktor_only);
  let p1 = pending_a.send(fraktor_b.address().clone(), "p-canonical", 0);
  let p2 = pending_a.send(pekko_b.clone(), "p-alias", 1);
  assert_eq!(p2.association_id(), p1.association_id());
  assert!(p2.handshake_req().is_none() && pending_a.association(2).is_none());
  let flushed_both = match pending_a.receive_handshake_rsp(&HandshakeRsp::new(fraktor_b.clone()), 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse, got {other:?}"),
  };
  assert_eq!(flushed_both, vec!["p-canonical", "p-alias"]);
  assert!(pending_a.on_tick(timeout_nanos).timed_out().is_empty());

  // Inbound canonical handshake -> outbound alias reuses association on Fraktor-only initiator.
  let mut inbound_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a.clone(), hs).with_artery_settings(&fraktor_only);
  assert!(matches!(
    inbound_a.receive_handshake_req(&HandshakeReq::new(fraktor_b.clone(), fraktor_a.address().clone()), 0),
    HandshakeInboundOutcome::AcceptedRequest { .. }
  ));
  let outbound_after_inbound = inbound_a.send(pekko_b.clone(), "after-inbound", 1);
  assert_eq!(outbound_after_inbound.association_id(), 1);
  assert_eq!(outbound_after_inbound.delivered(), &["after-inbound"]);
  assert!(inbound_a.association(2).is_none());

  // Timed-out alias -> canonical fallback completes on assoc 2 -> future alias reuses active assoc 2.
  let mut recovery_a: AssociationRegistry<&'static str> =
    AssociationRegistry::new(fraktor_a, hs).with_artery_settings(&fraktor_only);
  let timed = recovery_a.send(pekko_b.clone(), "lost", 0);
  assert_eq!(timed.association_id(), 1);
  assert_eq!(recovery_a.on_tick(timeout_nanos).timed_out(), slice::from_ref(&pekko_b));
  let canonical = recovery_a.send(fraktor_b.address().clone(), "recovered", timeout_nanos + 1);
  assert_eq!(canonical.association_id(), 2);
  let recovered = match recovery_a.receive_handshake_rsp(&HandshakeRsp::new(fraktor_b), timeout_nanos + 2) {
    | HandshakeInboundOutcome::AcceptedResponse { flushed, .. } => flushed,
    | other => panic!("expected AcceptedResponse, got {other:?}"),
  };
  assert_eq!(recovered, vec!["recovered"]);
  let reused = recovery_a.send(pekko_b, "after-recovery", timeout_nanos + 3);
  assert_eq!(reused.association_id(), 2);
  assert!(reused.handshake_req().is_none() && reused.delivered() == ["after-recovery"]);
}
