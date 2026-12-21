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

//! 1:1 MBT replay of `crates/fraktor-actor/specs/actor_protocol_override.qnt` (#2109)
//! against `ActorSystem` (`BootstrapSetup::with_protocol`) and `ArterySettings`
//! (`with_protocol`, `with_accept_protocol_names`, `accepts_protocol`).

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::panic::{self, catch_unwind, AssertUnwindSafe};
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
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload,
};
use fraktor_remote_kernel::kernel::artery::artery_settings::ArterySettings;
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
  json!({
    "tag": "Valid",
    "value": {
      "protocol": settings.protocol().as_str(),
      "accepted": accepted,
    }
  })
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

struct Harness {
  bootstrap_override: Option<ActorProtocol>,
  system_protocol: String,
  artery: Option<ArterySettings>,
}

impl Harness {
  fn new() -> Self {
    Self {
      bootstrap_override: None,
      system_protocol: system_protocol_for(None),
      artery: Some(ArterySettings::default()),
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
            },
          }
        }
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
