// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `dns_request_ids_contract.qnt` on the ids that a real `AsyncDnsResolver` reserves.
//!
//! The resolver has one DNS client and an id generator that goes round three ids. One tick is half of the
//! resolve timeout. The replay compares the id of each question, what the askers were told, which questions
//! the DNS client is asked to drop, and the number of ids drawn. The negative controls are six broken models
//! that the resolver has to leave.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::mem::take;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::io::dns::client::{Answer, DnsQuestion, DropRequest, Dropped, DuplicateId};
use fraktor_actor_kernel::kernel::io::dns::dns_protocol::{RequestType, Resolve, Resolved};
use fraktor_actor_kernel::kernel::io::dns::resolver::ResolveFailed;
use fraktor_actor_kernel::kernel::io::dns::settings::TtlSetting;
use fraktor_actor_port::id::{IdGenerationError, IdGenerator};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::dns_resolver_walk::{Asked, DnsResolverWalk, WalkSettings};
use super::replay_trail::{differences_after, Compared, Differences, Fields, Trail};
use crate::{mode_of_the_run, pick, Taken};

const SPEC: &str = "../kernel/specs/interface/dns_request_ids_contract.qnt";
const MODEL: &str = "dns_request_ids_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (60, 25);
const ID_COUNT: i16 = 3;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Name {
  FirstName,
  SecondName,
}

impl Name {
  const fn text(self) -> &'static str {
    match self {
      | Self::FirstName => "first.test",
      | Self::SecondName => "second.test",
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Notice {
  NobodyTold,
  Answered,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Question {
  NotSent,
  Sent(i16),
}

/// What can be seen of a `Slot` of the model from outside of the resolver.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Slot {
  sent: Question,
  told: Notice,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IdUse {
  drop_asked: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  first_name: Slot,
  second_name: Slot,
  uses: BTreeMap<i16, IdUse>,
  drawn: usize,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Seen,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Seen { first_name, second_name, uses, drawn } = &self.state;
    let dropped: Vec<_> = uses.iter().filter(|(_, used)| used.drop_asked).map(|(id, _)| id).collect();
    vec![
      ("firstName.sent", format!("{:?}", first_name.sent)),
      ("firstName.told", format!("{:?}", first_name.told)),
      ("secondName.sent", format!("{:?}", second_name.sent)),
      ("secondName.told", format!("{:?}", second_name.told)),
      ("dropAsked", format!("{dropped:?}")),
      ("drawn", drawn.to_string()),
    ]
  }
}

/// Goes round the ids, from the one that the step names.
#[derive(Default)]
struct RoundIds(Mutex<Round>);

#[derive(Default)]
struct Round {
  next: i16,
  drawn: usize,
}

impl RoundIds {
  fn start_at(&self, id: i16) {
    self.0.lock().unwrap().next = id;
  }

  fn take_drawn(&self) -> usize {
    take(&mut self.0.lock().unwrap().drawn)
  }
}

impl IdGenerator for RoundIds {
  fn next_id(&self) -> Result<i16, IdGenerationError> {
    let mut round = self.0.lock().unwrap();
    let id = round.next;
    round.next = (id + 1) % ID_COUNT;
    round.drawn += 1;
    Ok(id)
  }
}

struct Walk {
  resolver: DnsResolverWalk,
  ids: Arc<RoundIds>,
  /// The question for each name that waits for a reply, and where the reply goes to.
  questions: BTreeMap<Name, (i16, ActorRef)>,
  /// The addresses that a confirmed drop goes to.
  drops: BTreeMap<i16, ActorRef>,
  seen: Seen,
}

impl Walk {
  fn new() -> Self {
    let settings = WalkSettings {
      servers: 1,
      search_domains: Vec::new(),
      positive_ttl: TtlSetting::Never,
      negative_ttl: TtlSetting::Never,
    };
    let ids = Arc::<RoundIds>::default();
    let askers = [Name::FirstName.text(), Name::SecondName.text()];
    let resolver = DnsResolverWalk::new(settings, &askers, Arc::<RoundIds>::clone(&ids));
    let nothing = Slot { sent: Question::NotSent, told: Notice::NobodyTold };
    let seen = Seen { first_name: nothing, second_name: nothing, uses: BTreeMap::new(), drawn: 0 };
    let mut walk = Self { resolver, ids, questions: BTreeMap::new(), drops: BTreeMap::new(), seen };
    walk.end_step();
    walk
  }

  fn resolve(&mut self, name: Name, start: i16) {
    self.ids.start_at(start);
    let request_type = RequestType::Ip { ipv4: true, ipv6: false };
    self.resolver.resolve(name.text(), Resolve::with_request_type(name.text(), request_type));
    self.end_step();
  }

  fn reply(&mut self, name: Name, reply: impl FnOnce(&mut DnsResolverWalk, i16, &ActorRef)) {
    let (id, sender) = self.questions.remove(&name).expect("the question waits for a reply");
    reply(&mut self.resolver, id, &sender);
    self.end_step();
  }

  fn answer(&mut self, name: Name) {
    self.reply(name, |resolver, id, sender| resolver.reply(sender, Answer::new(id, Vec::new())));
  }

  fn duplicate_id(&mut self, name: Name, start: i16) {
    self.ids.start_at(start);
    self.reply(name, |resolver, id, sender| resolver.reply(sender, DuplicateId::new(id)));
  }

  fn fail(&mut self, name: Name) {
    let failure = Status::failure(io::Error::other("the DNS client failed"));
    self.reply(name, |resolver, _, sender| resolver.reply(sender, failure));
  }

  fn reply_unexpectedly(&mut self, name: Name) {
    self.reply(name, |resolver, _, sender| resolver.reply(sender, "something else"));
  }

  fn confirm_drop(&mut self, id: i16) {
    let sender = self.drops.remove(&id).expect("the drop waits for a reply");
    self.resolver.reply(&sender, Dropped::new(id));
    self.end_step();
  }

  fn refuse_drop(&mut self, id: i16) {
    let sender = self.drops.remove(&id).expect("the drop waits for a reply");
    self.resolver.reply(&sender, "something else");
    self.end_step();
  }

  fn tick(&mut self) {
    self.resolver.let_time_pass(2);
    self.end_step();
  }

  fn end_step(&mut self) {
    let mut uses: BTreeMap<_, _> = (0..ID_COUNT).map(|id| (id, IdUse { drop_asked: false })).collect();
    let [mut first_name, mut second_name] = [Name::FirstName, Name::SecondName].map(|name| self.told(name));
    for Asked { message, sender, .. } in self.resolver.take_asked() {
      if let Some(question) = message.downcast_ref::<DnsQuestion>() {
        let (name, slot) = if question.name() == Name::FirstName.text() {
          (Name::FirstName, &mut first_name)
        } else {
          (Name::SecondName, &mut second_name)
        };
        assert_eq!(*question, DnsQuestion::Question4 { id: question.id(), name: name.text().to_owned() });
        assert!(matches!(slot.sent, Question::NotSent), "{name:?}: one question in a step");
        slot.sent = Question::Sent(question.id());
        self.questions.insert(name, (question.id(), sender));
      } else {
        let id = message.downcast_ref::<DropRequest>().expect("a question or a drop").question().id();
        let used = uses.insert(id, IdUse { drop_asked: true });
        assert!(used.is_some_and(|used| !used.drop_asked), "the id {id} is dropped once in a step");
        self.drops.insert(id, sender);
      }
    }
    self.seen = Seen { first_name, second_name, uses, drawn: self.ids.take_drawn() };
  }

  /// What the asker of `name` was told in this step.
  fn told(&self, name: Name) -> Slot {
    let told = match &self.resolver.take_told(name.text())[..] {
      | [] => Notice::NobodyTold,
      | [reply] => match reply.downcast_ref::<Resolved>() {
        | Some(resolved) => {
          assert_eq!(*resolved, Resolved::new(name.text(), Vec::new()));
          Notice::Answered
        },
        | None => {
          let cause = reply.downcast_ref::<Status>().and_then(Status::cause);
          assert!(cause.is_some_and(|cause| cause.is::<ResolveFailed>()), "{reply:?}");
          Notice::Failed
        },
      },
      | replies => panic!("{name:?}: an asker is told once, and not {replies:?}"),
    };
    Slot { sent: Question::NotSent, told }
  }
}

struct IdsDriver {
  walk: Walk,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

/// Takes the steps that lead to a broken model, and the one that the resolver does in another way.
fn take_broken_step(action: &str) -> ReplayResult<Walk> {
  let mut walk = Walk::new();
  walk.resolve(Name::FirstName, 0);
  match action {
    | "mutantDuplicateFreesId" => walk.duplicate_id(Name::FirstName, 0),
    | "mutantFailureFreesId" => walk.fail(Name::FirstName),
    | "mutantRefusedDropFreesId" => {
      walk.fail(Name::FirstName);
      walk.refuse_drop(0);
    },
    | "mutantDropTimeoutFreesId" => {
      walk.fail(Name::FirstName);
      walk.tick();
      walk.tick();
    },
    | "mutantAnswerKeepsId" => walk.answer(Name::FirstName),
    | "mutantRetryKeepsDeadline" => {
      walk.tick();
      walk.duplicate_id(Name::FirstName, 1);
      walk.tick();
      return Ok(walk);
    },
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  walk.resolve(Name::SecondName, 0);
  Ok(walk)
}

impl ReplayDriver for IdsDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    let walk = &mut self.walk;
    match action {
      | "init" => *walk = Walk::new(),
      | "resolve" => walk.resolve(pick(step, "name")?, pick(step, "start")?),
      | "answer" => walk.answer(pick(step, "name")?),
      | "duplicateId" => walk.duplicate_id(pick(step, "name")?, pick(step, "start")?),
      | "failure" => walk.fail(pick(step, "name")?),
      | "unexpectedReply" => walk.reply_unexpectedly(pick(step, "name")?),
      | "confirmDrop" => walk.confirm_drop(pick(step, "id")?),
      | "refuseDrop" => walk.refuse_drop(pick(step, "id")?),
      | "tick" => walk.tick(),
      | broken => *walk = take_broken_step(broken)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl State<IdsDriver> for Compared<Observed> {
  fn from_driver(driver: &IdsDriver) -> ReplayResult<Self> {
    Ok(Self::observed(Observed { state: driver.walk.seen.clone() }, &driver.trail))
  }
}

impl Driver for IdsDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the actions taken, and where the resolver leaves the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = IdsDriver { walk: Walk::new(), trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x35".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps_taken, differences) = trail.borrow().outcome();
  assert_eq!(steps_taken, samples * (steps + 1), "{step}: every step of every walk is replayed");
  (taken.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (taken, differences) = replay("step", WALKS, mode);
  assert!(differences.is_empty(), "the resolver left the model: {differences:#?}");
  let actions =
    ["init", "resolve", "answer", "duplicateId", "failure", "unexpectedReply", "confirmDrop", "refuseDrop", "tick"];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The resolver leaves each broken model at its own step, for exactly these things that can be seen.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  for (step, found) in [
    ("mutantDuplicateFreesId", &[("secondName.sent", "Sent(0)", "Sent(2)"), ("drawn", "1", "3")][..]),
    ("mutantFailureFreesId", &[("secondName.sent", "Sent(0)", "Sent(1)"), ("drawn", "1", "2")]),
    ("mutantRefusedDropFreesId", &[("secondName.sent", "Sent(0)", "Sent(1)"), ("drawn", "1", "2")]),
    ("mutantDropTimeoutFreesId", &[("secondName.sent", "Sent(0)", "Sent(1)"), ("drawn", "1", "2")]),
    ("mutantAnswerKeepsId", &[("secondName.sent", "Sent(1)", "Sent(0)"), ("drawn", "2", "1")]),
    ("mutantRetryKeepsDeadline", &[("firstName.told", "Failed", "NobodyTold"), ("dropAsked", "[1]", "[]")]),
  ] {
    let (_, differences) = replay(step, (1, 1), mode);
    assert_eq!(differences, differences_after(step, found), "{step}: the action and both values");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dns_request_ids_match_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dns_request_ids_reject_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn dns_request_ids_match_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn dns_request_ids_reject_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
