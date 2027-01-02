// SPDX-License-Identifier: Apache-2.0
//! `member_status_contract.qnt` on real members.

use std::{cmp::Ordering, collections::BTreeSet, mem::discriminant};

use anyhow::{anyhow, bail, Result};
use fraktor_cluster_domain::{
  app_version::AppVersion,
  member::{
    DataCenter, DifferentDataCenters, InvalidStatusTransitionError, Member, MemberStatus, NodeKey, NodeUid, Roles,
    UpNumber,
  },
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::{
  de::{DeserializeOwned, Error},
  Deserialize, Deserializer,
};

use crate::divergence::{answer_at, Log};

const SPEC: &str = "../../crates/cluster/domain/specs/interface/member_status_contract.qnt";
const MAIN: &str = "member_status_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 8] = [
  ("lifecycleTest", 7),
  ("shutdownTest", 7),
  ("refusedChangeKeepsTheMemberTest", 4),
  ("ageTest", 12),
  ("highestNumberTest", 15),
  ("dataCentersTest", 6),
  ("mergeTest", 16),
  ("nodeOrderTest", 6),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Status {
  Joining,
  WeaklyUp,
  Up,
  Leaving,
  Exiting,
  Down,
  Removed,
  PreparingForShutdown,
  ReadyForShutdown,
}

impl From<Status> for MemberStatus {
  fn from(status: Status) -> Self {
    match status {
      | Status::Joining => Self::Joining,
      | Status::WeaklyUp => Self::WeaklyUp,
      | Status::Up => Self::Up,
      | Status::Leaving => Self::Leaving,
      | Status::Exiting => Self::Exiting,
      | Status::Down => Self::Down,
      | Status::Removed => Self::Removed,
      | Status::PreparingForShutdown => Self::PreparingForShutdown,
      | Status::ReadyForShutdown => Self::ReadyForShutdown,
    }
  }
}

impl From<MemberStatus> for Status {
  fn from(status: MemberStatus) -> Self {
    match status {
      | MemberStatus::Joining => Self::Joining,
      | MemberStatus::WeaklyUp => Self::WeaklyUp,
      | MemberStatus::Up => Self::Up,
      | MemberStatus::Leaving => Self::Leaving,
      | MemberStatus::Exiting => Self::Exiting,
      | MemberStatus::Down => Self::Down,
      | MemberStatus::Removed => Self::Removed,
      | MemberStatus::PreparingForShutdown => Self::PreparingForShutdown,
      | MemberStatus::ReadyForShutdown => Self::ReadyForShutdown,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Rise {
  NotUp,
  UpAt {
    #[serde(deserialize_with = "number")]
    value: i32,
  },
}

/// An integer inside a tagged value, which serde hands over as a number or as text.
fn number<'de, D: Deserializer<'de>>(from: D) -> Result<i32, D::Error> {
  #[derive(Deserialize)]
  #[serde(untagged)]
  enum Integer {
    Number(i32),
    Text(String),
  }
  match Integer::deserialize(from)? {
    | Integer::Number(number) => Ok(number),
    | Integer::Text(text) => text.parse().map_err(D::Error::custom),
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Dc {
  DefaultDc,
  OtherDc,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Side {
  Left,
  Right,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Place {
  Before,
  Same,
  After,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Change {
  was: Status,
  becomes: Status,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Created,
  Copied { value: Change },
  Refused { value: Change },
  IsOlder { value: bool },
  Kept { value: Side },
  OtherDataCenter,
  Ordered { value: Place },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct MemberView {
  address: i64,
  uid: i64,
  data_center: Dc,
  status: Status,
  rise: Rise,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  left: MemberView,
  right: MemberView,
  answer: Answer,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Node {
  /// Declared before the uid, so the derived order is the one that the cluster kernel needs.
  address: i64,
  uid: NodeUid,
}

impl NodeKey for Node {
  fn compare_address(&self, other: &Self) -> Ordering {
    self.address.cmp(&other.address)
  }
}

/// A role tells the two members apart, because a merge returns a member and not its side.
fn joined(side: Side, address: i64, uid: i64, data_center: Dc) -> Member<Node> {
  let name = match data_center {
    | Dc::DefaultDc => DataCenter::default(),
    | Dc::OtherDc => DataCenter::new("other"),
  };
  let role = match side {
    | Side::Left => "left",
    | Side::Right => "right",
  };
  let roles = Roles::new([role], name).expect("no role of a data center");
  Member::new(Node { address, uid: NodeUid::new(uid as u64) }, roles, AppVersion::default())
}

fn view(member: &Member<Node>) -> MemberView {
  MemberView {
    address: member.node().address,
    uid: member.node().uid.bits() as i64,
    data_center: if member.data_center() == &DataCenter::default() { Dc::DefaultDc } else { Dc::OtherDc },
    status: member.status().into(),
    rise: member.up_number().map_or(Rise::NotUp, |number| Rise::UpAt { value: number.get() }),
  }
}

struct Members {
  left: Member<Node>,
  right: Member<Node>,
  answer: Answer,
  log: Log<Answer>,
}

impl Members {
  fn new(log: Log<Answer>) -> Self {
    Self {
      left: joined(Side::Left, 1, 0, Dc::DefaultDc),
      right: joined(Side::Right, 2, 0, Dc::DefaultDc),
      answer: Answer::Created,
      log,
    }
  }

  /// The member of this side, and the other one.
  fn pair(&self, side: Side) -> (&Member<Node>, &Member<Node>) {
    match side {
      | Side::Left => (&self.left, &self.right),
      | Side::Right => (&self.right, &self.left),
    }
  }

  fn put(&mut self, side: Side, member: Member<Node>) {
    match side {
      | Side::Left => self.left = member,
      | Side::Right => self.right = member,
    }
  }

  fn change(
    &mut self,
    side: Side,
    copy: impl FnOnce(&Member<Node>) -> Result<Member<Node>, InvalidStatusTransitionError>,
  ) -> Answer {
    let was = self.pair(side).0.status().into();
    match copy(self.pair(side).0) {
      | Ok(member) => {
        let becomes = member.status().into();
        self.put(side, member);
        Answer::Copied { value: Change { was, becomes } }
      },
      | Err(refused) => Answer::Refused { value: Change { was: refused.from().into(), becomes: refused.to().into() } },
    }
  }

  fn call(&mut self, step: &dyn StepView) -> Result<Answer> {
    if step.action_taken() == "Init" {
      *self = Self::new(self.log.clone());
      return Ok(self.answer);
    }
    let side: Side = pick(step, "side")?;
    let (member, other) = self.pair(side);
    Ok(match step.action_taken() {
      | "Join" => {
        let joined = joined(side, pick(step, "address")?, pick(step, "uid")?, pick(step, "dataCenter")?);
        self.put(side, joined);
        Answer::Created
      },
      | "ChangeStatus" | "MutantRemovedRises" => {
        let status = pick::<Status>(step, "status")?.into();
        self.change(side, |member| member.copy_status(status))
      },
      | "MarkUp" => {
        let number = UpNumber::new(pick(step, "upNumber")?);
        self.change(side, |member| member.copy_up(number))
      },
      | "CompareAge"
      | "MutantNotUpIsOldest"
      | "MutantNotUpIsYoungest"
      | "MutantTieOnUid"
      | "MutantAgeAcrossDataCenters" => match member.is_older_than(other) {
        | Ok(value) => Answer::IsOlder { value },
        | Err(DifferentDataCenters) => Answer::OtherDataCenter,
      },
      | "Merge" | "MutantUpBeatsDown" | "MutantJoiningBeatsUp" => {
        match Member::highest_priority(member.clone(), other.clone()) {
          | Ok(kept) => Answer::Kept { value: if kept.has_role("left") { Side::Left } else { Side::Right } },
          | Err(DifferentDataCenters) => Answer::OtherDataCenter,
        }
      },
      | "CompareNodes" | "MutantUnsignedUid" => {
        let value = match NodeUid::compare_nodes(
          member.node().compare_address(other.node()),
          member.node().uid,
          other.node().uid,
        ) {
          | Ordering::Less => Place::Before,
          | Ordering::Equal => Place::Same,
          | Ordering::Greater => Place::After,
        };
        assert_eq!(member.cmp(other), member.node().cmp(other.node()), "members compare as their nodes");
        Answer::Ordered { value }
      },
      | other => bail!("unknown action `{other}`"),
    })
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| anyhow!("no argument `{name}`"))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for Members {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    self.answer = self.call(step)?;
    self.log.borrow_mut().push((step.action_taken().to_owned(), self.answer));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    Ok(View { left: view(&self.left), right: view(&self.right), answer: self.answer })
  }
}

impl State<Members> for View {
  fn from_driver(driver: &Members) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Members {
  type State = View;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

fn run_config(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  }
}

fn walk_config() -> TestRunner<RunConfig> {
  TestRunner {
    test_name: "random walks".to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("init".to_string()),
      step: Some("step".to_string()),
      max_samples: Some(40),
      max_steps: Some(16),
      seed: SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Members) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Members) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walk_config(), driver),
    | ReplayMode::Live => run_test(driver, walk_config()),
  }
}

/// The answer of the crate where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> Answer {
  let log = Log::default();
  answer_at(replay_run(run, Members::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn members_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Members::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Members::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  let every = ["ChangeStatus", "CompareAge", "CompareNodes", "Init", "Join", "MarkUp", "Merge"];
  assert_eq!(actions, BTreeSet::from(every), "the walks must take every action");
  for answer in [
    Answer::IsOlder { value: true },
    Answer::IsOlder { value: false },
    Answer::Kept { value: Side::Left },
    Answer::Kept { value: Side::Right },
    Answer::OtherDataCenter,
    Answer::Ordered { value: Place::Before },
    Answer::Ordered { value: Place::Same },
    Answer::Ordered { value: Place::After },
  ] {
    assert!(calls.iter().any(|(_, seen)| *seen == answer), "the walks must see {answer:?}");
  }
  let change = Change { was: Status::Up, becomes: Status::Up };
  let refused = discriminant(&Answer::Refused { value: change });
  assert!(calls.iter().any(|(_, seen)| discriminant(seen) == refused), "the walks must see a refused change");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_removed_member_that_comes_up_diverges() {
  let answer = departs("mutantRemovedRisesTest", 2, "MutantRemovedRises");
  assert_eq!(answer, Answer::Refused { value: Change { was: Status::Removed, becomes: Status::Up } });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_member_without_a_number_that_is_older_diverges() {
  assert_eq!(departs("mutantNotUpIsOldestTest", 2, "MutantNotUpIsOldest"), Answer::IsOlder { value: false });
}

/// A member that came up with `i32::MAX` is not older than every member that is not up.
#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_highest_number_that_beats_a_member_without_one_diverges() {
  assert_eq!(departs("mutantNotUpIsYoungestTest", 2, "MutantNotUpIsYoungest"), Answer::IsOlder { value: false });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_forgets_down_diverges() {
  assert_eq!(departs("mutantUpBeatsDownTest", 3, "MutantUpBeatsDown"), Answer::Kept { value: Side::Right });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_goes_back_to_joining_diverges() {
  assert_eq!(departs("mutantJoiningBeatsUpTest", 2, "MutantJoiningBeatsUp"), Answer::Kept { value: Side::Right });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_age_that_the_uid_decides_diverges() {
  assert_eq!(departs("mutantTieOnUidTest", 2, "MutantTieOnUid"), Answer::IsOlder { value: false });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_age_across_data_centers_diverges() {
  assert_eq!(departs("mutantAgeAcrossDataCentersTest", 2, "MutantAgeAcrossDataCenters"), Answer::OtherDataCenter);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_unsigned_uid_diverges() {
  assert_eq!(departs("mutantUnsignedUidTest", 2, "MutantUnsignedUid"), Answer::Ordered { value: Place::Before });
}
