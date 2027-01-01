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

//! Replays `dns_resolution_contract.qnt` on a real `AsyncDnsResolver` with its `SimpleDnsCache`.
//!
//! | spec | the walk |
//! |---|---|
//! | `resolve`, `resolveAtOnce` | an asker sends a `Resolve` for a name, or for one that needs no question |
//! | `resolveNamedZone` | the same for an IPv6 address whose zone is the name of an interface |
//! | `answer`, `failure` | a DNS client replies to the last question for the key |
//! | `timeout` | the resolve timeout passes |
//!
//! After each step the replay compares the questions that the DNS clients got, what the askers were told and
//! what the cache keeps, for each key. The negative controls are thirteen broken models that the resolver has
//! to leave.

mod support {
  mod dns_request_ids_mbt_test;
  mod dns_resolver_walk;
  mod replay_trail;
  #[expect(dead_code, reason = "this replay moves the clock and asks for no single task")]
  mod stepped_scheduler;
  #[expect(dead_code, reason = "this replay moves the clock and asks for no single task")]
  mod stepped_scheduler_advance;
  mod system_in_place;
  pub(super) use dns_resolver_walk::{Asked, DnsResolverWalk, WalkSettings};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::mem::replace;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::rc::Rc;
use std::sync::atomic::{AtomicI16, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::io::dns::client::{Answer, DnsQuestion, DropRequest};
use fraktor_actor_kernel::kernel::io::dns::dns_protocol::{RequestType, Resolve, Resolved};
use fraktor_actor_kernel::kernel::io::dns::dns_resource_records::ResourceRecord;
use fraktor_actor_kernel::kernel::io::dns::resolver::{ResolveFailed, UnknownHost};
use fraktor_actor_kernel::kernel::io::dns::settings::{Ttl, TtlSetting};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::id::{IdGenerationError, IdGenerator};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Asked, Compared, Differences, DnsResolverWalk, Fields, Trail, WalkSettings};

const SPEC: &str = "../kernel/specs/interface/dns_resolution_contract.qnt";
const MODEL: &str = "dns_resolution_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (22, 25);
const SEARCH_DOMAIN: &str = "search.test";
const AT_ONCE: &str = "at-once";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Key {
  RelativeV4,
  DottedBoth,
  DottedSrv,
}

const KEYS: [Key; 3] = [Key::RelativeV4, Key::DottedBoth, Key::DottedSrv];

impl Key {
  /// The name that is asked for, which names the asker as well.
  const fn name(self) -> &'static str {
    match self {
      | Self::RelativeV4 => "relative",
      | Self::DottedBoth => "both.test",
      | Self::DottedSrv => "srv.test",
    }
  }

  /// The names that the resolver has to try, in this order: `ndots` is 1.
  fn names(self) -> [String; 2] {
    let (given, searched) = (self.name().to_owned(), format!("{}.{SEARCH_DOMAIN}", self.name()));
    if matches!(self, Self::RelativeV4) {
      [searched, given]
    } else {
      [given, searched]
    }
  }

  fn request(self) -> Resolve {
    let request_type = match self {
      | Self::RelativeV4 => RequestType::Ip { ipv4: true, ipv6: false },
      | Self::DottedBoth => RequestType::Ip { ipv4: true, ipv6: true },
      | Self::DottedSrv => RequestType::Srv,
    };
    Resolve::with_request_type(self.name(), request_type)
  }

  /// The one record that a DNS client finds for a question.
  fn record(self, name: &str, is_first: bool) -> ResourceRecord {
    let (name, ttl) = (name.to_owned(), a_day());
    match (self, is_first) {
      | (Self::DottedSrv, _) => {
        ResourceRecord::Srv { name, ttl, priority: 1, weight: 1, port: 1, target: "target.test".to_owned() }
      },
      | (_, true) => ResourceRecord::A { name, ttl, ip: IpAddr::V4(Ipv4Addr::LOCALHOST) },
      | (_, false) => ResourceRecord::Aaaa { name, ttl, ip: Ipv6Addr::LOCALHOST, scope_id: None },
    }
  }

  /// The additional record that comes with a service location.
  fn additional(self) -> Vec<ResourceRecord> {
    match self {
      | Self::DottedSrv => vec![Self::RelativeV4.record("target.test", true)],
      | Self::RelativeV4 | Self::DottedBoth => Vec::new(),
    }
  }
}

fn a_day() -> Ttl {
  Ttl::from_positive(Duration::from_secs(86_400)).expect("a positive duration")
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Reach {
  LinkLocal,
  SiteLocal,
  #[serde(rename = "OtherReach")]
  Other,
}

/// An interface of the model, which `ModelInterfaces` of the walk knows by its name.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Interface {
  #[serde(rename = "NoInterface")]
  Missing,
  LinkOnly,
  SiteOnly,
  OtherOnly,
  EveryReach,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
struct ZonedName {
  address: Reach,
  interface: Interface,
}

impl ZonedName {
  fn all() -> impl Iterator<Item = Self> {
    use Interface::{EveryReach, LinkOnly, Missing, OtherOnly, SiteOnly};
    let interfaces = [Missing, LinkOnly, SiteOnly, OtherOnly, EveryReach];
    let reaches = [Reach::LinkLocal, Reach::SiteLocal, Reach::Other];
    reaches.into_iter().flat_map(move |address| interfaces.map(|interface| Self { address, interface }))
  }

  const fn ip(self) -> Ipv6Addr {
    match self.address {
      | Reach::LinkLocal => LINK_LOCAL,
      | Reach::SiteLocal => Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 1),
      | Reach::Other => Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1),
    }
  }

  const fn zone(self) -> &'static str {
    match self.interface {
      | Interface::Missing => "none",
      | Interface::LinkOnly => "link",
      | Interface::SiteOnly => "site",
      | Interface::OtherOnly => "other",
      | Interface::EveryReach => "every",
    }
  }
}

const LINK_LOCAL: Ipv6Addr = Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Immediate {
  Localhost,
  Literal,
  NumericZone,
  NamedZone(ZonedName),
  MalformedLiteral,
}

impl Immediate {
  fn all() -> impl Iterator<Item = Self> {
    let others = [Self::Localhost, Self::Literal, Self::NumericZone, Self::MalformedLiteral];
    others.into_iter().chain(ZonedName::all().map(Self::NamedZone))
  }

  fn name(self) -> String {
    match self {
      | Self::Localhost => "localhost".to_owned(),
      | Self::Literal => "192.0.2.7".to_owned(),
      | Self::NumericZone => "fe80::1%3".to_owned(),
      | Self::NamedZone(zoned) => format!("{}%{}", zoned.ip(), zoned.zone()),
      | Self::MalformedLiteral => "256.1.1.1".to_owned(),
    }
  }

  /// The record of the address that `name` stands for, with the scope that the resolver gave it.
  fn address(self, scope_id: Option<u32>) -> ResourceRecord {
    let (name, ttl) = (self.name(), Ttl::effectively_forever());
    match self {
      | Self::Localhost => ResourceRecord::A { name, ttl, ip: IpAddr::V4(Ipv4Addr::LOCALHOST) },
      | Self::Literal | Self::MalformedLiteral => {
        ResourceRecord::A { name, ttl, ip: IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)) }
      },
      | Self::NumericZone => ResourceRecord::Aaaa { name, ttl, ip: LINK_LOCAL, scope_id },
      | Self::NamedZone(zoned) => ResourceRecord::Aaaa { name, ttl, ip: zoned.ip(), scope_id },
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Scope {
  NoScope,
  ScopeId(u32),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
struct Address {
  name: Immediate,
  scope: Scope,
}

#[derive(Clone, Debug, PartialEq)]
struct Found {
  name: usize,
  first: bool,
  second: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Outcome {
  Records(Found),
  NoRecords(usize),
  ResolveFailed,
}

#[derive(Clone, Debug, PartialEq)]
enum Memory {
  Nothing,
  Kept(Outcome),
}

#[derive(Clone, Debug, PartialEq)]
struct Attempt {
  name: usize,
  server: usize,
  first: bool,
  second: bool,
}

#[derive(Clone, Debug, PartialEq)]
enum Questions {
  NotSent,
  Sent(Attempt),
}

#[derive(Clone, Debug, PartialEq)]
struct Reply {
  outcome: Outcome,
  askers: usize,
}

#[derive(Clone, Debug, PartialEq)]
enum Notice {
  NobodyTold,
  Told(Reply),
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum QuestionState {
  NotAsked,
  Pending,
  Found,
  Empty,
  Failed,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum ResultKind {
  NoResult,
  Records,
  NoRecords,
  ResolveFailed,
}

/// The model stores a single copy of the name and the two questions per key.
#[derive(Deserialize)]
struct ModelSlot {
  name: usize,
  server: usize,
  first: QuestionState,
  second: QuestionState,
  outcome: ResultKind,
  kept: bool,
  sent: bool,
  told: usize,
}

impl TryFrom<ModelSlot> for Slot {
  type Error = &'static str;

  fn try_from(slot: ModelSlot) -> Result<Self, Self::Error> {
    let ModelSlot { name, server, first, second, outcome, kept, sent, told } = slot;
    let result = || match outcome {
      | ResultKind::NoResult => Err("a cached or delivered reply needs an outcome"),
      | ResultKind::Records => Ok(Outcome::Records(Found {
        name,
        first: first == QuestionState::Found,
        second: second == QuestionState::Found,
      })),
      | ResultKind::NoRecords => Ok(Outcome::NoRecords(name)),
      | ResultKind::ResolveFailed => Ok(Outcome::ResolveFailed),
    };
    let questions =
      Attempt { name, server, first: first == QuestionState::Pending, second: second == QuestionState::Pending };
    Ok(Self {
      kept: if kept { Memory::Kept(result()?) } else { Memory::Nothing },
      sent: if sent { Questions::Sent(questions) } else { Questions::NotSent },
      told: if told == 0 { Notice::NobodyTold } else { Notice::Told(Reply { outcome: result()?, askers: told }) },
    })
  }
}

/// What can be seen of a `Slot` of the model from outside of the resolver.
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "ModelSlot")]
struct Slot {
  kept: Memory,
  sent: Questions,
  told: Notice,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum AtOnce {
  #[serde(rename = "NothingAtOnce")]
  Nothing,
  AddressOf(Address),
  FailureOf(Immediate),
  UnknownHost(Immediate),
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Policies {
  keeps_records: bool,
  keeps_empty: bool,
}

/// The policies that the broken models start from.
const DEFAULT_POLICIES: Policies = Policies { keeps_records: true, keeps_empty: false };

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  #[serde(rename = "relativeV4")]
  relative_v4: Slot,
  dotted_both: Slot,
  dotted_srv: Slot,
  at_once: AtOnce,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Seen,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Seen { relative_v4, dotted_both, dotted_srv, at_once } = &self.state;
    let slots = [
      (["relativeV4.kept", "relativeV4.sent", "relativeV4.told"], relative_v4),
      (["dottedBoth.kept", "dottedBoth.sent", "dottedBoth.told"], dotted_both),
      (["dottedSrv.kept", "dottedSrv.sent", "dottedSrv.told"], dotted_srv),
    ];
    let mut fields = vec![("atOnce", format!("{at_once:?}"))];
    for ([kept, sent, told], slot) in slots {
      fields.push((kept, format!("{:?}", slot.kept)));
      fields.push((sent, format!("{:?}", slot.sent)));
      fields.push((told, format!("{:?}", slot.told)));
    }
    fields
  }
}

/// Never gives an id twice, so this replay has no id that is used up.
#[derive(Default)]
struct CountingIds(AtomicI16);

impl IdGenerator for CountingIds {
  fn next_id(&self) -> Result<i16, IdGenerationError> {
    Ok(self.0.fetch_add(1, Ordering::Relaxed))
  }
}

/// The last question of each kind for a key, with the address that the reply goes to.
type LastQuestions = [[Option<(DnsQuestion, ActorRef)>; 2]; 3];

struct Walk {
  resolver: DnsResolverWalk,
  last_questions: LastQuestions,
  seen: Seen,
}

impl Walk {
  fn new(policies: Policies) -> Self {
    let ttl = |keeps: bool| if keeps { TtlSetting::Forever } else { TtlSetting::Never };
    let settings = WalkSettings {
      servers: 2,
      search_domains: vec![SEARCH_DOMAIN.to_owned()],
      positive_ttl: ttl(policies.keeps_records),
      negative_ttl: ttl(policies.keeps_empty),
    };
    let askers = [KEYS[0].name(), KEYS[1].name(), KEYS[2].name(), AT_ONCE];
    let resolver = DnsResolverWalk::new(settings, &askers, Arc::<CountingIds>::default());
    let mut last_questions = LastQuestions::default();
    let seen = look(&resolver, &mut last_questions);
    Self { resolver, last_questions, seen }
  }

  fn resolve(&mut self, key: Key) {
    self.resolver.resolve(key.name(), key.request());
    self.end_step();
  }

  fn resolve_at_once(&mut self, name: Immediate) {
    self.resolver.resolve(AT_ONCE, Resolve::new(name.name().as_str()));
    self.end_step();
  }

  /// Replies to the last question of a kind. Without `found` the reply is a failure.
  fn reply(&mut self, key: Key, is_first: bool, found: Option<bool>) {
    let question = self.last_questions[key as usize][usize::from(!is_first)].take();
    let (question, sender) = question.expect("the question waits for a reply");
    match found {
      | Some(true) => {
        let answer = Answer::new(question.id(), vec![key.record(question.name(), is_first)]);
        self.resolver.reply(&sender, answer.with_additional_records(key.additional()));
      },
      | Some(false) => self.resolver.reply(&sender, Answer::new(question.id(), Vec::new())),
      | None => self.resolver.reply(&sender, Status::failure(io::Error::other("the DNS client failed"))),
    }
    self.end_step();
  }

  fn time_out(&mut self) {
    self.resolver.let_time_pass(1);
    self.end_step();
  }

  fn end_step(&mut self) {
    self.seen = look(&self.resolver, &mut self.last_questions);
  }
}

/// Reads what the step did, and keeps the questions that can be replied to.
fn look(resolver: &DnsResolverWalk, last_questions: &mut LastQuestions) -> Seen {
  let mut sent = KEYS.map(|_| Questions::NotSent);
  for Asked { server, message, sender } in resolver.take_asked() {
    let Some(question) = message.downcast_ref::<DnsQuestion>() else {
      assert!(message.is::<DropRequest>(), "a DNS client gets {message:?}");
      continue;
    };
    let (key, name) = key_of(question);
    let is_second = matches!(question, DnsQuestion::Question6 { .. });
    let questions = &mut sent[key as usize];
    let attempt = Attempt { name, server, first: !is_second, second: is_second };
    *questions = match replace(questions, Questions::NotSent) {
      | Questions::NotSent => Questions::Sent(attempt),
      | Questions::Sent(first) => {
        assert!(first.first && is_second, "{key:?}: one attempt in a step, IPv4 first, and not {question:?}");
        assert_eq!((first.name, first.server), (name, server), "{key:?}: both questions are alike");
        Questions::Sent(Attempt { second: true, ..first })
      },
    };
    last_questions[key as usize][usize::from(is_second)] = Some((question.clone(), sender));
  }
  let [relative_v4, dotted_both, dotted_srv] = sent;
  let slot = |key: Key, sent| Slot { kept: kept(resolver, key), sent, told: told(resolver, key) };
  Seen {
    relative_v4: slot(Key::RelativeV4, relative_v4),
    dotted_both: slot(Key::DottedBoth, dotted_both),
    dotted_srv: slot(Key::DottedSrv, dotted_srv),
    at_once: at_once(&resolver.take_told(AT_ONCE)),
  }
}

/// The key that a question belongs to, and which of its names is asked for.
fn key_of(question: &DnsQuestion) -> (Key, usize) {
  let place = |key: Key| key.names().iter().position(|name| name == question.name()).map(|place| (key, place));
  let (key, name) = KEYS.into_iter().find_map(place).unwrap_or_else(|| panic!("nobody asked for {question:?}"));
  let is_srv = matches!(question, DnsQuestion::Srv { .. });
  assert_eq!(is_srv, key == Key::DottedSrv, "{key:?}: {question:?}");
  (key, name)
}

fn kept(resolver: &DnsResolverWalk, key: Key) -> Memory {
  resolver.cache.cached(&key.request()).map_or(Memory::Nothing, |resolved| Memory::Kept(outcome(key, &resolved)))
}

fn told(resolver: &DnsResolverWalk, key: Key) -> Notice {
  let replies = resolver.take_told(key.name());
  let Some(first) = replies.first().map(|reply| outcome_of_reply(key, reply)) else {
    return Notice::NobodyTold;
  };
  for reply in &replies {
    assert_eq!(format!("{:?}", outcome_of_reply(key, reply)), format!("{first:?}"), "every asker is told the same");
  }
  Notice::Told(Reply { outcome: first, askers: replies.len() })
}

fn outcome_of_reply(key: Key, reply: &Message) -> Outcome {
  match reply.downcast_ref::<Resolved>() {
    | Some(resolved) => outcome(key, resolved),
    | None => {
      assert!(is_resolve_failed(reply), "{key:?}: {reply:?}");
      Outcome::ResolveFailed
    },
  }
}

fn is_resolve_failed(reply: &Message) -> bool {
  let cause = reply.downcast_ref::<Status>().filter(|status| status.is_failure()).and_then(Status::cause);
  cause.is_some_and(|cause| cause.is::<ResolveFailed>())
}

/// Reads which questions had an answer, and checks the records and their order.
fn outcome(key: Key, resolved: &Resolved) -> Outcome {
  let names = key.names();
  let name = names.iter().position(|name| name == resolved.name()).expect("a name of the key");
  let records = resolved.records();
  let second = key.record(resolved.name(), false);
  let first = records.first().is_some_and(|record| key != Key::DottedBoth || *record != second);
  let second = key == Key::DottedBoth && records.last() == Some(&second);
  let expected: Vec<_> = [(first, true), (second, false)]
    .into_iter()
    .filter(|(found, _)| *found)
    .map(|(_, is_first)| key.record(resolved.name(), is_first))
    .collect();
  assert_eq!(records, expected, "{key:?}: the records of the answers, in the order of the questions");
  let additional = if first { key.additional() } else { Vec::new() };
  assert_eq!(resolved.additional_records(), additional, "{key:?}: the additional records of the answers");
  if first || second {
    Outcome::Records(Found { name, first, second })
  } else {
    Outcome::NoRecords(name)
  }
}

fn at_once(replies: &[Message]) -> AtOnce {
  let [reply] = replies else {
    assert!(replies.is_empty(), "one asker is told once: {replies:?}");
    return AtOnce::Nothing;
  };
  if let Some(resolved) = reply.downcast_ref::<Resolved>() {
    let name = Immediate::all().find(|name| name.name() == resolved.name()).expect("a name of the walk");
    let scope_id = match resolved.records() {
      | [ResourceRecord::Aaaa { scope_id, .. }] => *scope_id,
      | _ => None,
    };
    assert_eq!(*resolved, Resolved::new(name.name().as_str(), vec![name.address(scope_id)]));
    return AtOnce::AddressOf(Address { name, scope: scope_id.map_or(Scope::NoScope, Scope::ScopeId) });
  }
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause).expect("a failure with its cause");
  let text = cause.to_string();
  let name = Immediate::all().find(|name| text.contains(&name.name())).expect("the failure names its name");
  if cause.is::<UnknownHost>() {
    return AtOnce::UnknownHost(name);
  }
  assert!(is_resolve_failed(reply), "{reply:?}");
  AtOnce::FailureOf(name)
}

/// The actions of the model that the walks took.
type Taken = BTreeSet<String>;

struct ResolverDriver {
  walk: Walk,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// Takes the steps that lead to a broken model, and the one that the resolver does in another way.
fn take_broken_step(action: &str) -> ReplayResult<Walk> {
  let mut walk = Walk::new(DEFAULT_POLICIES);
  match action {
    | "mutantEmptyAnswerFailsOver" => {
      walk.resolve(Key::DottedSrv);
      walk.reply(Key::DottedSrv, true, Some(false));
    },
    | "mutantFailureKeepsKeyInFlight" => {
      walk.resolve(Key::RelativeV4);
      walk.reply(Key::RelativeV4, true, None);
      walk.reply(Key::RelativeV4, true, None);
      walk.resolve(Key::RelativeV4);
    },
    | "mutantFirstFailureWaits" | "mutantSecondFailureDecides" => {
      walk.resolve(Key::DottedBoth);
      walk.reply(Key::DottedBoth, action == "mutantFirstFailureWaits", None);
    },
    | "mutantFailureKeepsName" => {
      walk.resolve(Key::RelativeV4);
      walk.reply(Key::RelativeV4, true, Some(false));
      walk.reply(Key::RelativeV4, true, None);
    },
    | "mutantSecondAskerAsksAgain" => {
      walk.resolve(Key::DottedSrv);
      walk.resolve(Key::DottedSrv);
    },
    | "mutantNeverIsKept" => {
      walk.resolve(Key::DottedSrv);
      walk.reply(Key::DottedSrv, true, Some(false));
      walk.reply(Key::DottedSrv, true, Some(false));
      walk.resolve(Key::DottedSrv);
    },
    | "mutantNamedZoneIsDropped" | "mutantNamedZoneAlwaysFails" | "mutantNamedZoneTakesAnotherScope" => {
      walk
        .resolve_at_once(Immediate::NamedZone(ZonedName { address: Reach::LinkLocal, interface: Interface::LinkOnly }));
    },
    | "mutantUnknownZoneIsNotResolved" => {
      let unknown = ZonedName { address: Reach::LinkLocal, interface: Interface::Missing };
      walk.resolve_at_once(Immediate::NamedZone(unknown));
    },
    | "mutantScopeOfAnotherReach" => {
      walk
        .resolve_at_once(Immediate::NamedZone(ZonedName { address: Reach::SiteLocal, interface: Interface::LinkOnly }));
    },
    | "mutantMalformedLiteralFails" => walk.resolve_at_once(Immediate::MalformedLiteral),
    | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
  }
  Ok(walk)
}

impl ReplayDriver for ResolverDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    let walk = &mut self.walk;
    match action {
      | "init" => {
        let policies = Policies { keeps_records: pick(step, "keepsRecords")?, keeps_empty: pick(step, "keepsEmpty")? };
        *walk = Walk::new(policies);
      },
      | "resolve" => walk.resolve(pick(step, "key")?),
      | "resolveAtOnce" => walk.resolve_at_once(pick(step, "name")?),
      | "resolveNamedZone" => {
        let zoned = ZonedName { address: pick(step, "address")?, interface: pick(step, "interface")? };
        walk.resolve_at_once(Immediate::NamedZone(zoned));
      },
      | "answer" => walk.reply(pick(step, "key")?, pick(step, "isFirst")?, Some(pick(step, "found")?)),
      | "failure" => walk.reply(pick(step, "key")?, pick(step, "isFirst")?, None),
      | "timeout" => walk.time_out(),
      | broken => *walk = take_broken_step(broken)?,
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl State<ResolverDriver> for Compared<Observed> {
  fn from_driver(driver: &ResolverDriver) -> ReplayResult<Self> {
    Ok(Self::observed(Observed { state: driver.walk.seen.clone() }, &driver.trail))
  }
}

impl Driver for ResolverDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the actions taken, and where the resolver leaves the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = ResolverDriver { walk: Walk::new(DEFAULT_POLICIES), trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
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
  let actions = ["init", "resolve", "resolveAtOnce", "resolveNamedZone", "answer", "failure", "timeout"];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
}

/// The resolver leaves each broken model at its own step, for exactly these things that can be seen.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  const FIRST_ATTEMPT: &str = "Sent(Attempt { name: 0, server: 0, first: true, second: false })";
  const LINK_ZONE: &str =
    "AddressOf(Address { name: NamedZone(ZonedName { address: LinkLocal, interface: LinkOnly }), \
                           scope: ScopeId(11) })";
  for (step, found) in [
    (
      "mutantEmptyAnswerFailsOver",
      &[(
        "dottedSrv.sent",
        "Sent(Attempt { name: 0, server: 1, first: true, second: false })",
        "Sent(Attempt { name: 1, server: 0, first: true, second: false })",
      )][..],
    ),
    ("mutantFailureKeepsKeyInFlight", &[("relativeV4.sent", "NotSent", FIRST_ATTEMPT)]),
    (
      "mutantFirstFailureWaits",
      &[("dottedBoth.sent", "NotSent", "Sent(Attempt { name: 0, server: 1, first: true, second: true })")],
    ),
    (
      "mutantSecondFailureDecides",
      &[("dottedBoth.sent", "Sent(Attempt { name: 0, server: 1, first: true, second: true })", "NotSent")],
    ),
    (
      "mutantFailureKeepsName",
      &[(
        "relativeV4.sent",
        "Sent(Attempt { name: 1, server: 1, first: true, second: false })",
        "Sent(Attempt { name: 0, server: 1, first: true, second: false })",
      )],
    ),
    ("mutantSecondAskerAsksAgain", &[("dottedSrv.sent", FIRST_ATTEMPT, "NotSent")]),
    (
      "mutantNeverIsKept",
      &[
        ("dottedSrv.kept", "Kept(NoRecords(1))", "Nothing"),
        ("dottedSrv.sent", "NotSent", FIRST_ATTEMPT),
        ("dottedSrv.told", "Told(Reply { outcome: NoRecords(1), askers: 1 })", "NobodyTold"),
      ],
    ),
    (
      "mutantNamedZoneIsDropped",
      &[(
        "atOnce",
        "AddressOf(Address { name: NamedZone(ZonedName { address: LinkLocal, interface: LinkOnly }), scope: NoScope })",
        LINK_ZONE,
      )],
    ),
    (
      "mutantNamedZoneAlwaysFails",
      &[("atOnce", "FailureOf(NamedZone(ZonedName { address: LinkLocal, interface: LinkOnly }))", LINK_ZONE)],
    ),
    (
      "mutantNamedZoneTakesAnotherScope",
      &[(
        "atOnce",
        "AddressOf(Address { name: NamedZone(ZonedName { address: LinkLocal, interface: LinkOnly }), \
         scope: ScopeId(14) })",
        LINK_ZONE,
      )],
    ),
    (
      "mutantUnknownZoneIsNotResolved",
      &[(
        "atOnce",
        "FailureOf(NamedZone(ZonedName { address: LinkLocal, interface: Missing }))",
        "UnknownHost(NamedZone(ZonedName { address: LinkLocal, interface: Missing }))",
      )],
    ),
    (
      "mutantScopeOfAnotherReach",
      &[(
        "atOnce",
        "AddressOf(Address { name: NamedZone(ZonedName { address: SiteLocal, interface: LinkOnly }), \
         scope: ScopeId(11) })",
        "UnknownHost(NamedZone(ZonedName { address: SiteLocal, interface: LinkOnly }))",
      )],
    ),
    ("mutantMalformedLiteralFails", &[("atOnce", "FailureOf(MalformedLiteral)", "UnknownHost(MalformedLiteral)")]),
  ] {
    let (_, differences) = replay(step, (1, 1), mode);
    assert_eq!(differences, differences_after(step, found), "{step}: the action, the key and both values");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn async_dns_resolver_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn async_dns_resolver_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn async_dns_resolver_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn async_dns_resolver_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
