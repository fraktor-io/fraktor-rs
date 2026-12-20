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

//! 1:1 MBT replay of `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt`
//! (#431) against `SubclassLinks`, plus negative controls. The fixtures hold
//! integers, booleans, strings and lists only, so a small reader parses them
//! without a JSON library, which this dependency-free crate cannot use.

use core::str::from_utf8;

use fraktor_actor_typed_domain::eventstream::SubclassLinks;

const CLASSES: [i64; 4] = [0, 1, 2, 3];

enum Json {
  Int(i64),
  Bool(bool),
  Str(String),
  List(Vec<Json>),
  Object(Vec<(String, Json)>),
}

struct Reader<'a> {
  text: &'a [u8],
  at:   usize,
}

impl Reader<'_> {
  fn skip_space(&mut self) {
    while self.text[self.at].is_ascii_whitespace() {
      self.at += 1;
    }
  }

  fn eat(&mut self, byte: u8) -> bool {
    self.skip_space();
    let found = self.text[self.at] == byte;
    self.at += usize::from(found);
    found
  }

  fn string(&mut self) -> String {
    assert!(self.eat(b'"'), "a string at {}", self.at);
    let start = self.at;
    while self.text[self.at] != b'"' {
      self.at += 1;
    }
    self.at += 1;
    String::from_utf8(self.text[start..self.at - 1].to_vec()).expect("utf-8")
  }

  fn items<T>(&mut self, close: u8, mut item: impl FnMut(&mut Self) -> T) -> Vec<T> {
    let mut items = Vec::new();
    if self.eat(close) {
      return items;
    }
    loop {
      items.push(item(self));
      if self.eat(close) {
        return items;
      }
      assert!(self.eat(b','), "a comma at {}", self.at);
    }
  }

  fn value(&mut self) -> Json {
    self.skip_space();
    match self.text[self.at] {
      | b'"' => Json::Str(self.string()),
      | b'[' => {
        self.at += 1;
        Json::List(self.items(b']', Self::value))
      },
      | b'{' => {
        self.at += 1;
        Json::Object(self.items(b'}', |reader| {
          let key = reader.string();
          assert!(reader.eat(b':'), "a colon at {}", reader.at);
          (key, reader.value())
        }))
      },
      | b't' | b'f' => {
        let value = self.text[self.at] == b't';
        self.at += if value { 4 } else { 5 };
        Json::Bool(value)
      },
      | _ => {
        let start = self.at;
        while self.text[self.at] == b'-' || self.text[self.at].is_ascii_digit() {
          self.at += 1;
        }
        Json::Int(from_utf8(&self.text[start..self.at]).expect("ascii").parse().expect("an integer"))
      },
    }
  }
}

impl Json {
  fn field(&self, name: &str) -> &Json {
    match self {
      | Json::Object(fields) => &fields.iter().find(|(key, _)| key == name).expect("the field exists").1,
      | _ => panic!("an object"),
    }
  }

  fn list(&self) -> &[Json] {
    match self {
      | Json::List(items) => items,
      | _ => panic!("a list"),
    }
  }

  fn int(&self) -> i64 {
    match self {
      | Json::Int(value) => *value,
      | _ => panic!("an integer"),
    }
  }

  fn bool(&self) -> bool {
    match self {
      | Json::Bool(value) => *value,
      | _ => panic!("a bool"),
    }
  }

  fn str(&self) -> &str {
    match self {
      | Json::Str(value) => value,
      | _ => panic!("a string"),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct ReachesDivergence {
  from:     i64,
  to:       i64,
  expected: bool,
  actual:   bool,
}

struct ReachesObservation {
  reachable:  Vec<(i64, i64)>,
  divergence: Option<ReachesDivergence>,
}

#[derive(Debug)]
struct Mismatch {
  run:                String,
  step:               usize,
  action:             String,
  model_routes:       Vec<(i64, i64)>,
  routes:             Vec<(i64, i64)>,
  model_added:        Vec<(i64, i64, bool, bool)>,
  added:              Vec<(i64, i64, bool, bool)>,
  model_reachable:    Vec<(i64, i64)>,
  reachable:          Vec<(i64, i64)>,
  reaches_divergence: Option<ReachesDivergence>,
}

fn observe_reaches(links: &SubclassLinks<i64>, model_reachable: &[(i64, i64)]) -> ReachesObservation {
  let mut reachable = Vec::new();
  let mut divergence = None;
  for from in CLASSES {
    for to in CLASSES {
      let actual = links.reaches(from, to);
      if actual {
        reachable.push((from, to));
      }
      let expected = model_reachable.contains(&(from, to));
      if actual != expected && divergence.is_none() {
        divergence = Some(ReachesDivergence { from, to, expected, actual });
      }
    }
  }
  ReachesObservation { reachable, divergence }
}

/// Replays one run: each `declare` of the model is a `declare` of the same
/// links, and the routes it adds, every route afterwards, and `reaches` for
/// every pair of classes (including equal pairs) must match.
fn replay_run(run: &str, frames: &[Json]) -> Result<(), Box<Mismatch>> {
  let mut links = SubclassLinks::<i64>::new();
  let mut routes: Vec<(i64, i64)> = Vec::new();
  for (step, frame) in frames.iter().enumerate() {
    let action = frame.field("action").str();
    let mut added: Vec<(i64, i64, bool, bool)> = Vec::new();
    if action == "init" {
      links = SubclassLinks::new();
      routes.clear();
    } else {
      assert!(action.starts_with("declare("), "unexpected action in {run}: {action}");
      let child = frame.field("lastChild").int();
      let parent = frame.field("lastParent").int();
      for route in links.declare(child, parent) {
        routes.push((route.from(), route.to()));
        added.push((route.from(), route.to(), route.continues_below(), route.continues_above()));
      }
    }
    let pair = |item: &Json| (item.list()[0].int(), item.list()[1].int());
    let mut model_routes: Vec<(i64, i64)> = frame.field("routes").list().iter().map(pair).collect();
    let mut model_added: Vec<(i64, i64, bool, bool)> = frame
      .field("lastAdded")
      .list()
      .iter()
      .map(|a| (a.list()[0].int(), a.list()[1].int(), a.list()[2].bool(), a.list()[3].bool()))
      .collect();
    let mut model_reachable: Vec<(i64, i64)> = frame.field("reachable").list().iter().map(pair).collect();
    model_routes.sort_unstable();
    model_added.sort_unstable();
    model_reachable.sort_unstable();
    routes.sort_unstable();
    added.sort_unstable();
    let observation = observe_reaches(&links, &model_reachable);
    if added != model_added
      || routes != model_routes
      || observation.reachable != model_reachable
      || observation.divergence.is_some()
    {
      return Err(Box::new(Mismatch {
        run: run.to_string(),
        step,
        action: action.to_string(),
        model_routes,
        routes,
        model_added,
        added,
        model_reachable,
        reachable: observation.reachable,
        reaches_divergence: observation.divergence,
      }));
    }
  }
  Ok(())
}

fn replay_fixture(json: &str) -> Result<(), Box<Mismatch>> {
  let fixture = Reader { text: json.as_bytes(), at: 0 }.value();
  let Json::Object(runs) = fixture else { panic!("an object of runs") };
  assert!(!runs.is_empty(), "the fixture holds runs");
  runs.iter().try_for_each(|(run, frames)| replay_run(run, frames.list()))
}

fn diverges_at(json: &str, run: &str, step: usize, action: &str) -> Box<Mismatch> {
  let mismatch = replay_fixture(json).expect_err("the mutant's runs must diverge from SubclassLinks");
  assert_eq!((mismatch.run.as_str(), mismatch.step, mismatch.action.as_str()), (run, step, action));
  mismatch
}

#[test]
fn typed_event_subclass_links_replays_the_runs() {
  replay_fixture(include_str!("typed_event_subclass_links_traces.json")).expect("positive traces must match");
}

#[test]
fn typed_event_subclass_links_rejects_skipping_routes_above_the_parent() {
  let json = include_str!("typed_event_subclass_links_skips_above_traces.json");
  let mismatch = diverges_at(json, "declareBelowFirstTest", 3, "declare(2, 1)");
  assert_eq!(mismatch.model_routes, [(1, 0), (2, 1), (3, 1), (3, 2)]);
  assert_eq!(mismatch.routes, [(1, 0), (2, 0), (2, 1), (3, 0), (3, 1), (3, 2)]);
  assert_eq!(mismatch.model_added, [(2, 1, false, false), (3, 1, true, false)]);
  assert_eq!(mismatch.added, [(2, 0, false, true), (2, 1, false, false), (3, 0, true, true), (3, 1, true, false)]);
}

#[test]
fn typed_event_subclass_links_rejects_skipping_routes_below_the_child() {
  let json = include_str!("typed_event_subclass_links_skips_below_traces.json");
  let mismatch = diverges_at(json, "declareChainTest", 2, "declare(1, 0)");
  assert_eq!(mismatch.model_routes, [(1, 0), (2, 1)]);
  assert_eq!(mismatch.routes, [(1, 0), (2, 0), (2, 1)]);
  assert_eq!(mismatch.model_added, [(1, 0, false, false)]);
  assert_eq!(mismatch.added, [(1, 0, false, false), (2, 0, true, false)]);
}

#[test]
fn typed_event_subclass_links_rejects_keeping_self_routes() {
  let json = include_str!("typed_event_subclass_links_keeps_self_routes_traces.json");
  let mismatch = diverges_at(json, "declareCycleTest", 2, "declare(1, 0)");
  assert_eq!(mismatch.model_routes, [(0, 0), (0, 1), (1, 0), (1, 1)]);
  assert_eq!(mismatch.routes, [(0, 1), (1, 0)]);
  assert_eq!(mismatch.model_added, [(0, 0, true, false), (1, 0, false, false), (1, 1, false, true)]);
  assert_eq!(mismatch.added, [(1, 0, false, false)]);
}

#[test]
fn typed_event_subclass_links_rejects_dropping_self_reaches() {
  let json = include_str!("typed_event_subclass_links_drops_self_reaches_traces.json");
  let mismatch = diverges_at(json, "reachesSelfAndRoutedTest", 0, "init");
  assert_eq!(mismatch.reaches_divergence, Some(ReachesDivergence { from: 0, to: 0, expected: false, actual: true }));
  assert_eq!(mismatch.model_reachable, []);
  assert_eq!(mismatch.reachable, [(0, 0), (1, 1), (2, 2), (3, 3)]);
}
