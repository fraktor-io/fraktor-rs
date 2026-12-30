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

//! Model-based tests that replay `specs/listeners_order.qnt` traces against
//! [`Subscribers`], via `quint-connect`.
//!
//! Listener `n` of the spec is the handle at index `n` of [`listeners`], whose
//! paths and uids put them in that order under [`ActorRef::compare_to`] while
//! neither their rendered paths nor their identifiers do.
//!
//! - `listen(a)` and `bugListen(a)`: a [`Subscribe`] of listener `a`.
//! - `deafen(a)`: an [`Unsubscribe`] of listener `a`.
//!
//! The compared state is read from the order in which a [`WithSubscribers`]
//! visits the listeners: `members` is the listeners it visits and `before`
//! is every pair `(x, y)` it visits `x` before `y`. The negative control
//! replays the spec's broken `bugListen`, which appends in registration order;
//! the set keeps the order, so the replay stops on `before`.

use alloc::{collections::BTreeSet, format, string::String, string::ToString, vec::Vec};
use core::cmp::Ordering;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::super::Subscribers;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::routing::listeners::{Subscribe, Unsubscribe, WithSubscribers};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt};
use fraktor_actor_domain::actor::Address;

use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/listeners_order_contract.qnt";
const SEED: &str = "0x1510";
const SAMPLES: usize = 100;
const STEPS: usize = 10;

/// The listeners in the order of `ActorRef.compareTo`, with identifiers that
/// run against it.
fn listeners() -> Vec<ActorRef> {
  let shapes: [(&[&str], i32); 5] = [
    (&["user", "p", "a"], 1),
    (&["user", "a", "b"], 1),
    (&["user", "b", "c"], 1),
    (&["user", "c"], 1),
    (&["user", "c"], 2),
  ];
  shapes
    .iter()
    .enumerate()
    .map(|(rank, (elements, uid))| {
      let root = RootActorPath::new(Address::new("pekko", "ListenersOrder"));
      let path = elements.iter().fold(ActorPath::from_root(root), |path, element| path.with_child(element));
      ActorRef::new(100 - rank as u64, 0, path, Arc::new(FunctionBoundary::ignoring())).with_uid(*uid)
    })
    .collect()
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ListenersOrderState {
  members: BTreeSet<i64>,
  before: BTreeSet<(i64, i64)>,
}

struct ListenersOrderDriver {
  listeners: Vec<ActorRef>,
  subscribers: Subscribers,
  walk: Vec<i64>,
}

impl Default for ListenersOrderDriver {
  fn default() -> Self {
    Self { listeners: listeners(), subscribers: Subscribers::new(), walk: Vec::new() }
  }
}

impl ListenersOrderDriver {
  fn listener(&self, a: i64) -> Result<ActorRef> {
    usize::try_from(a)
      .ok()
      .and_then(|index| self.listeners.get(index).cloned())
      .ok_or_else(|| io::Error::other(format!("listener `{a}` out of range")).into())
  }

  fn manage(&mut self, message: Message) {
    assert!(self.subscribers.handle_management(&message), "a management message");
    let visited = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&visited);
    let listeners = self.listeners.clone();
    let with_subscribers = WithSubscribers::new(move |actor: &ActorRef| {
      let rank = listeners.iter().position(|listener| listener == actor).expect("a known listener");
      recorded.lock().push(rank as i64);
    });
    assert!(self.subscribers.handle_management(&Message::new(with_subscribers)), "a management message");
    self.walk = visited.lock().clone();
  }
}

impl State<ListenersOrderDriver> for ListenersOrderState {
  fn from_driver(driver: &ListenersOrderDriver) -> Result<Self> {
    let walk = &driver.walk;
    let before = walk.iter().enumerate().flat_map(|(i, x)| walk[i + 1..].iter().map(move |y| (*x, *y))).collect();
    Ok(Self { members: walk.iter().copied().collect(), before })
  }
}

impl ReplayDriver for ListenersOrderDriver {
  type State = ListenersOrderState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => *self = Self::default(),
      | "listen" | "bugListen" => {
        let listener = self.listener(pick_i64(step, "a")?)?;
        self.manage(Message::new(Subscribe::new(listener)));
      },
      | "deafen" => {
        let listener = self.listener(pick_i64(step, "a")?)?;
        self.manage(Message::new(Unsubscribe::new(listener)));
      },
      | other => return Err(io::Error::other(format!("unexpected listeners order action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ListenersOrderDriver {
  type State = ListenersOrderState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
fn the_listeners_follow_compare_to_and_not_their_text_or_identifiers() {
  let listeners = listeners();
  for pair in listeners.windows(2) {
    assert_eq!(pair[0].compare_to(&pair[1]), Ordering::Less, "{} orders before {}", pair[0], pair[1]);
  }
  let texts: Vec<String> = listeners.iter().map(|listener| listener.path().to_string()).collect();
  let mut sorted_texts = texts.clone();
  sorted_texts.sort();
  assert_ne!(texts, sorted_texts, "the rendered paths sort differently");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn listeners_order_matches_quint_spec() {
  run_mbt("listeners_order_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, ListenersOrderDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_walk_in_registration_order() {
  let config = Config {
    test_name: String::from("listeners_order_stepBugRegistrationOrder"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugRegistrationOrder")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugRegistrationOrder",
    ListenersOrderDriver::default(),
    Some("bugListen"),
    |model, rust| model.before != rust.before,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}
