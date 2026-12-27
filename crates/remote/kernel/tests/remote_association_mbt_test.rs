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

//! `quint-connect` replay and negative controls for `specs/interface/remote_association_contract.qnt`
//! (#442, #2497), driving the real `AssociationRegistry`.

extern crate fraktor_remote_testkit;

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  env::temp_dir,
  fmt, fs,
  path::Path,
  process,
  rc::Rc,
  time::Duration,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  association::{AssociationRegistry, DuplicateHandshakeStage, RoutedHandshakeItem},
  control::{HandshakeReq, UniqueAddress},
  handshake::HandshakeTransportSettings,
};
use fraktor_remote_kernel_domain::{
  association_state::{InboundDeliveryDecision, IncarnationTransition, UidQuarantineStatus, UidRegistrationDecision},
  framing::StreamId,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{self, run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::{to_value, Value};

const SPEC: &str = "specs/interface/remote_association_contract.qnt";
const SEED: &str = "0x2497";
const UIDS: [u64; 3] = [10, 20, 100];
/// `quarantine-idle-outbound-after` of these tests.
const AFTER: Duration = Duration::from_secs(3600);

/// The spec's state as the public API of the registry shows it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  uid_owner: BTreeMap<u64, u32>,
  first_owner: BTreeMap<u64, u32>,
  inc1: u32,
  inc2: u32,
  peer1: u64,
  peer2: u64,
  quar1: BTreeSet<u64>,
  quar2: BTreeSet<u64>,
  harmless1: BTreeSet<u64>,
  harmless2: BTreeSet<u64>,
  last_assoc: u32,
  last_uid: u64,
  last_reg: String,
  last_trans: String,
  last_delivery: String,
  last_sent_quarantined: bool,
  uid_state1: String,
  uid_state2: String,
  last_status: String,
  last_is_quarantined: bool,
  last_is_harmless: bool,
  last_removed: BTreeSet<u32>,
}

/// What a test reads after the runner has consumed the driver.
#[derive(Clone, Default)]
struct Log {
  steps: Rc<RefCell<usize>>,
  action: Rc<RefCell<String>>,
  divergence: Rc<RefCell<Option<String>>>,
}

impl fmt::Debug for Log {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "step {} {}", self.steps.borrow(), self.action.borrow())
  }
}

#[derive(Debug, Deserialize)]
#[serde(from = "Observed")]
struct ComparedState {
  observed: Observed,
  log: Option<Log>,
}

impl From<Observed> for ComparedState {
  fn from(observed: Observed) -> Self {
    Self { observed, log: None }
  }
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let (implementation, spec) = if self.log.is_some() { (self, other) } else { (other, self) };
    let fields = |state: &Observed| match to_value(state).expect("plain data") {
      | Value::Object(fields) => fields,
      | other => panic!("a state is a record, got {other}"),
    };
    let (actual, expected) = (fields(&implementation.observed), fields(&spec.observed));
    let Some((field, want)) = expected.iter().find(|(field, want)| actual.get(*field) != Some(want)) else {
      return true;
    };
    let log = implementation.log.as_ref().expect("one side is the implementation");
    let step = log.steps.borrow().saturating_sub(1);
    *log.divergence.borrow_mut() =
      Some(format!("step {step} {}.{field}: spec {want}, implementation {}", log.action.borrow(), actual[field]));
    false
  }
}

/// The two associations of the spec are the ones of two addresses. The registry gives each a new ID when it
/// was removed.
struct RegistryDriver {
  registry: AssociationRegistry<()>,
  now_nanos: u64,
  first_owner: BTreeMap<u64, u32>,
  last_reg: &'static str,
  last_trans: &'static str,
  last_delivery: &'static str,
  last_sent_quarantined: bool,
  last_target: (u32, u64),
  last_removed: BTreeSet<u32>,
  log: Log,
}

fn address(assoc: u32) -> Address {
  let port = 2550 + u16::try_from(assoc).expect("association 1 or 2");
  Address::with_host_port("pekko", &format!("peer{assoc}"), "127.0.0.1", port)
}

fn pick<'de, T: Deserialize<'de>>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("the step has no `{name}`"));
  T::deserialize(value.clone()).expect("a value of the spec")
}

impl RegistryDriver {
  fn new(log: Log) -> Self {
    let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2550), 100);
    let registry = AssociationRegistry::new(local, HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
    let mut driver = Self {
      registry,
      now_nanos: 0,
      first_owner: UIDS.map(|uid| (uid, 0)).into(),
      last_reg: "none",
      last_trans: "none",
      last_delivery: "none",
      last_sent_quarantined: false,
      last_target: (0, 0),
      last_removed: BTreeSet::new(),
      log,
    };
    driver.ensure_associations();
    driver
  }

  fn ensure_associations(&mut self) {
    for assoc in [1, 2] {
      self.registry.ensure_association(address(assoc), self.now_nanos);
    }
  }

  /// The registry's ID of the association that the spec calls `assoc`; 0 is the local address.
  fn id_of(&self, assoc: u32) -> u32 {
    if assoc == 0 {
      return 0;
    }
    self.registry.association_by_address(&address(assoc)).expect("one association for each address").id()
  }

  fn owner_of(&self, uid: u64) -> u32 {
    let owner = self.registry.association_by_uid(uid).map(|association| association.remote().clone());
    owner.map_or(0, |remote| if remote == address(1) { 1 } else { 2 })
  }

  fn complete_handshake(&mut self, assoc: u32, uid: u64) {
    let (completion, _) = self.registry.complete_handshake_by_id(self.id_of(assoc), uid, self.now_nanos);
    self.last_reg = match completion.registration() {
      | UidRegistrationDecision::Registered => "registered",
      | UidRegistrationDecision::AlreadyOwned => "already_owned",
      | UidRegistrationDecision::Collision { .. } => "collision",
      | UidRegistrationDecision::RejectedSelfAddress => "rejected_self",
    };
    self.last_trans = match completion.transition() {
      | None => "none",
      | Some(IncarnationTransition::InitialRegistration) => "initial",
      | Some(IncarnationTransition::Unchanged) => "unchanged",
      | Some(IncarnationTransition::NewIncarnation { .. }) => "new_incarnation",
    };
    self.last_sent_quarantined = completion.sends_quarantined();
  }

  fn inbound_message(&mut self, origin_uid: u64) {
    self.last_delivery = match self.registry.evaluate_inbound(origin_uid) {
      | InboundDeliveryDecision::Deliver => "deliver",
      | InboundDeliveryDecision::DropUnknownOrigin => "drop_unknown",
      | InboundDeliveryDecision::DropQuarantined => "drop_quarantined",
      | InboundDeliveryDecision::DropHarmlessQuarantined => "drop_harmless",
    };
  }

  fn remove_unused(&mut self, waited: bool) {
    if waited {
      self.now_nanos += u64::try_from(AFTER.as_nanos()).expect("an hour");
    }
    let removed = self.registry.remove_unused_quarantined(self.now_nanos, AFTER);
    self.last_removed = removed.iter().map(|gone| if gone.remote() == &address(1) { 1 } else { 2 }).collect();
    self.ensure_associations();
  }
}

impl ReplayDriver for RegistryDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    *self.log.steps.borrow_mut() += 1;
    action.clone_into(&mut self.log.action.borrow_mut());
    (self.last_reg, self.last_trans, self.last_delivery, self.last_sent_quarantined) = ("none", "none", "none", false);
    self.last_removed.clear();
    self.last_target = match action {
      | "Init" | "RemoveUnused" => (0, 0),
      // The registry takes the UID alone. The connection of the step decides nothing.
      | "InboundMessage" => {
        let uid = pick(step, "uid");
        (self.owner_of(uid), uid)
      },
      | _ => (pick(step, "assoc"), pick(step, "uid")),
    };
    let (assoc, uid) = self.last_target;
    match action {
      | "Init" => *self = Self::new(self.log.clone()),
      | "CompleteHandshake" => self.complete_handshake(assoc, uid),
      | "QuarantineUid" => {
        let harmless = pick(step, "harmless");
        self.registry.quarantine_uid(self.id_of(assoc), uid, harmless, self.now_nanos);
      },
      | "InboundMessage" => self.inbound_message(uid),
      | "RemoveUnused" => self.remove_unused(pick(step, "waited")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    for uid in UIDS {
      let owner = self.owner_of(uid);
      let first = self.first_owner.entry(uid).or_default();
      if *first == 0 || owner == 0 {
        *first = owner;
      }
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let [a1, a2] = [1, 2].map(|assoc| self.registry.association(self.id_of(assoc)).expect("an association"));
    let (assoc, uid) = self.last_target;
    let status = self
      .registry
      .association(self.id_of(assoc))
      .map_or(UidQuarantineStatus::NotQuarantined, |association| association.quarantine_status(uid));
    let [harmless1, harmless2] = [a1, a2].map(|association| {
      let quarantined = association.quarantined_uids().iter().copied();
      quarantined.filter(|&uid| association.quarantine_status(uid).is_harmless()).collect()
    });
    for (number, association) in [(1, a1), (2, a2)] {
      let owned: BTreeSet<u64> = UIDS.into_iter().filter(|&uid| self.owner_of(uid) == number).collect();
      assert_eq!(association.known_uids(), &owned, "association {number} knows the UIDs registered for it");
    }
    let observed = Observed {
      uid_owner: UIDS.map(|uid| (uid, self.owner_of(uid))).into(),
      first_owner: self.first_owner.clone(),
      inc1: a1.incarnation(),
      inc2: a2.incarnation(),
      peer1: a1.peer_uid().unwrap_or(0),
      peer2: a2.peer_uid().unwrap_or(0),
      quar1: a1.quarantined_uids().clone(),
      quar2: a2.quarantined_uids().clone(),
      harmless1,
      harmless2,
      last_assoc: assoc,
      last_uid: uid,
      last_reg: self.last_reg.to_owned(),
      last_trans: self.last_trans.to_owned(),
      last_delivery: self.last_delivery.to_owned(),
      last_sent_quarantined: self.last_sent_quarantined,
      uid_state1: format!("{:?}", a1.uid_state()),
      uid_state2: format!("{:?}", a2.uid_state()),
      last_status: format!("{status:?}"),
      last_is_quarantined: status.is_quarantined(),
      last_is_harmless: status.is_harmless(),
      last_removed: self.last_removed.clone(),
    };
    Ok(ComparedState { observed, log: Some(self.log.clone()) })
  }
}

impl State<RegistryDriver> for ComparedState {
  fn from_driver(driver: &RegistryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RegistryDriver {
  type State = ComparedState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// The number of the steps of `run`, or where the implementation left it.
fn verdict(run: &str, log: &Log, result: QuintResult) -> Result<usize, String> {
  match (result, log.divergence.take()) {
    | (Ok(()), None) => Ok(*log.steps.borrow()),
    | (Err(_), Some(divergence)) => Err(divergence),
    | (other, _) => panic!("{run}: the replay stopped without a divergence: {other:?}"),
  }
}

fn replay(run: &str) -> Result<usize, String> {
  let log = Log::default();
  let driver = RegistryDriver::new(log.clone());
  let result = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_association_contract/{run}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = TestRunner {
        test_name: run.into(),
        gen_config: TestConfig {
          spec: SPEC.into(),
          main: Some("remote_association".into()),
          test: run.into(),
          max_samples: Some(1),
          seed: SEED.into(),
        },
      };
      run_test(driver, config)
    },
  };
  verdict(run, &log, result)
}

/// `source` without the `.expect(...)` of its runs. A mutant breaks what the runs expect, and quint gives no
/// trace of a run that fails.
fn without_expects(source: &str) -> String {
  let mut kept = String::new();
  let mut rest = source;
  while let Some(at) = rest.find(".expect(") {
    kept.push_str(&rest[..at]);
    let mut depth = 0_usize;
    let close = rest[at..].find(|c| {
      depth = depth + usize::from(c == '(') - usize::from(c == ')');
      c == ')' && depth == 0
    });
    rest = &rest[at + close.expect("a closed expectation") + 1..];
  }
  kept + rest
}

/// Replays `run` of a copy of the spec in which `replace` stands for `find`.
fn replay_mutant(name: &str, find: &str, replace: &str, run: &str) -> Result<usize, String> {
  let mut source = fs::read_to_string(SPEC).expect("read the spec");
  assert_eq!(source.matches(find).count(), 1, "mutant {name}: `{find}` must stand in the spec once");
  source = source.replacen(find, replace, 1);
  let dir = temp_dir().join(format!("remote_association_{name}_{}", process::id()));
  fs::create_dir_all(&dir).expect("create the directory of the mutant");
  let spec = dir.join("remote_association_contract.qnt");
  fs::write(&spec, without_expects(&source)).expect("write the mutant");
  let config = runner::Config {
    test_name: format!("{run} {name}"),
    gen_config: runner::TestConfig {
      spec: spec.to_str().expect("a UTF-8 temporary path").to_string(),
      main: Some("remote_association".into()),
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  };
  let log = Log::default();
  let driver = RegistryDriver::new(log.clone());
  let entry_id = format!("remote_association_contract/mutant/{name}");
  let result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
  } else {
    run_test(driver, config)
  };
  fs::remove_dir_all(&dir).expect("remove the mutant");
  verdict(run, &log, result)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_association_runs_replay() {
  for (run, steps) in [
    ("localUidFromDistinctAddressAllowedTest", 3),
    ("samePeerReRegistrationIdempotentTest", 3),
    ("crossAssociationCollisionPreservesOwnerTest", 5),
    ("earlierUidIsDeliveredTest", 8),
    ("quarantineOfTheOwnerCountsOnEveryConnectionTest", 6),
    ("quarantineOfAnEarlierUidIsIgnoredTest", 9),
    ("delayedOldUidHandshakeRspAndQuarantineTest", 8),
    ("removalForgetsEveryUidTest", 11),
    ("uidIsFreeAfterTheRemovalTest", 11),
    ("selfAddressRejectedAndHarmlessQuarantineTest", 5),
  ] {
    assert_eq!(replay(run), Ok(steps), "{run}");
  }
}

const FIXED: &str = "pure val BUG: str = \"Fixed\"";

/// Each mutant breaks one rule of the spec, and the replay must stop at the step that takes it.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_association_rejects_mutants() {
  let bug = |name: &str| format!("pure val BUG: str = \"{name}\"");
  let complete = "completeHandshakeWith(assoc, uid, false, false)";
  for (name, find, replace, run, divergence) in [
    (
      "reject_local_uid",
      complete,
      "completeHandshakeWith(assoc, uid, true, false)".to_owned(),
      "localUidFromDistinctAddressAllowedTest",
      r#"step 1 CompleteHandshake.firstOwner: spec {"10":0,"100":0,"20":0}, implementation {"10":0,"100":1,"20":0}"#,
    ),
    (
      "collision_overwrites_owner",
      complete,
      "completeHandshakeWith(assoc, uid, false, true)".to_owned(),
      "crossAssociationCollisionPreservesOwnerTest",
      r#"step 2 CompleteHandshake.lastReg: spec "registered", implementation "collision""#,
    ),
    (
      "deliver_quarantined_uid",
      "inboundMessageWith(assoc, originUid, false)",
      "inboundMessageWith(assoc, originUid, true)".to_owned(),
      "delayedOldUidHandshakeRspAndQuarantineTest",
      r#"step 4 InboundMessage.lastDelivery: spec "deliver", implementation "drop_quarantined""#,
    ),
    (
      "quarantined_peer_known",
      FIXED,
      bug("BugQuarantinedPeerKnown"),
      "delayedOldUidHandshakeRspAndQuarantineTest",
      r#"step 2 QuarantineUid.uidState1: spec "UidKnown", implementation "UidQuarantined""#,
    ),
    (
      "harmless_is_plain",
      FIXED,
      bug("BugHarmlessIsPlain"),
      "selfAddressRejectedAndHarmlessQuarantineTest",
      "step 3 QuarantineUid.lastIsHarmless: spec false, implementation true",
    ),
    (
      "harmless_not_quarantined",
      FIXED,
      bug("BugHarmlessNotQuarantined"),
      "selfAddressRejectedAndHarmlessQuarantineTest",
      "step 3 QuarantineUid.lastIsQuarantined: spec false, implementation true",
    ),
    (
      "plain_is_harmless",
      FIXED,
      bug("BugPlainIsHarmless"),
      "delayedOldUidHandshakeRspAndQuarantineTest",
      "step 2 QuarantineUid.lastIsHarmless: spec true, implementation false",
    ),
    (
      "forgets_earlier_uid",
      FIXED,
      bug("BugForgetsEarlierUid"),
      "earlierUidIsDeliveredTest",
      r#"step 3 InboundMessage.lastDelivery: spec "drop_unknown", implementation "deliver""#,
    ),
    (
      "asks_the_connection",
      FIXED,
      bug("BugAsksTheConnection"),
      "crossAssociationCollisionPreservesOwnerTest",
      r#"step 3 InboundMessage.lastDelivery: spec "drop_unknown", implementation "deliver""#,
    ),
    (
      "quarantines_earlier_uid",
      FIXED,
      bug("BugQuarantinesEarlierUid"),
      "quarantineOfAnEarlierUidIsIgnoredTest",
      "step 3 QuarantineUid.lastIsQuarantined: spec true, implementation false",
    ),
    (
      "removal_keeps_uids",
      FIXED,
      bug("BugRemovalKeepsUids"),
      "removalForgetsEveryUidTest",
      r#"step 7 RemoveUnused.firstOwner: spec {"10":1,"100":2,"20":1}, implementation {"10":0,"100":2,"20":0}"#,
    ),
    (
      "removes_known_peer",
      FIXED,
      bug("BugRemovesKnownPeer"),
      "removalForgetsEveryUidTest",
      r#"step 7 RemoveUnused.firstOwner: spec {"10":0,"100":0,"20":0}, implementation {"10":0,"100":2,"20":0}"#,
    ),
  ] {
    assert_eq!(replay_mutant(name, find, &replace, run), Err(divergence.to_owned()), "mutant {name}");
  }
}

/// `removedAfterQuarantined` (`Association.scala:1210-1264`): the association goes with all UIDs of its peer,
/// and the caller gets the messages that never left.
#[test]
fn a_removed_association_gives_back_the_messages_that_wait() {
  let after = u64::try_from(AFTER.as_nanos()).expect("an hour");
  for waiting in 0..4 {
    let messages: Vec<usize> = (0..waiting).collect();
    let local = UniqueAddress::new(Address::with_host_port("pekko", "local", "127.0.0.1", 2550), 100);
    let mut registry: AssociationRegistry<usize> =
      AssociationRegistry::new(local, HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
    registry.ensure_association(address(1), 0);
    for &message in &messages {
      assert!(registry.send(address(1), message, 0).delivered().is_empty());
    }
    assert!(registry.remove_unused_quarantined(after - 1, AFTER).is_empty(), "it was used too recently");
    let mut removed = registry.remove_unused_quarantined(after, AFTER);
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].drain_waiting(), messages);
    assert!(registry.association_by_address(&address(1)).is_none());
  }
}

#[test]
fn missing_association_does_not_claim_uid_ownership() {
  let local = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut registry: AssociationRegistry<&'static str> =
    AssociationRegistry::new(local, HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
  let assoc_id = registry.ensure_association(Address::with_host_port("pekko", "sysA", "hostA", 1001), 0);
  let (missing, _) = registry.complete_handshake_by_id(999, 42, 1);
  assert!(missing.transition().is_none());
  assert!(registry.association_by_uid(42).is_none());
  let (real, _) = registry.complete_handshake_by_id(assoc_id, 42, 2);
  assert!(real.registration().permits_completion() && real.transition().is_some());
  assert_eq!(registry.association_by_uid(42).map(|a| a.id()), Some(assoc_id));
}

#[test]
fn preserves_arrival_lane_on_passthrough() {
  let addr_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let addr_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut registry =
    AssociationRegistry::new(addr_b.clone(), HandshakeTransportSettings::DEFAULT.lane(StreamId::Control));
  let assoc_id = registry.ensure_association(addr_a.address().clone(), 0);
  let stage = DuplicateHandshakeStage::new(3);
  let req = HandshakeReq::new(addr_a.clone(), addr_b.address().clone());
  assert_eq!(
    stage.route(&registry, assoc_id, 2, RoutedHandshakeItem::User("u")),
    vec![(RoutedHandshakeItem::User("u"), 2)]
  );
  let (done, _) = registry.complete_handshake_by_id(assoc_id, addr_a.uid(), 1);
  assert!(done.registration().permits_completion());
  assert_eq!(
    stage.route(&registry, assoc_id, 2, RoutedHandshakeItem::HandshakeReq(req.clone())),
    vec![(RoutedHandshakeItem::HandshakeReq(req), 2)]
  );
  assert_eq!(
    stage.route(&registry, assoc_id, 1, RoutedHandshakeItem::User("v")),
    vec![(RoutedHandshakeItem::User("v"), 1)]
  );
}
