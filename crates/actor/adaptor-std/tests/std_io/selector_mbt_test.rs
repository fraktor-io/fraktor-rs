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

//! Replays `std_io_selector_boundary.qnt` on real sockets of the loopback, and its broken models.

use std::collections::BTreeSet;
use std::net::{TcpListener, TcpStream};
use std::rc::Rc;

use fraktor_actor_port::io::ids::ChannelKey;
use fraktor_actor_port::io::IoEvent;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use quint_connect::runner::{run_test, Config, RunConfig};
use socket2::SockRef;

use super::{Opened, RealSelector, Server, Watch, ANY, SELECTOR};
use crate::support::Differences;

const SPEC: &str = "specs/boundary/std_io_selector_boundary.qnt";
const MODEL: &str = "std_io_selector_boundary";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 25);

/// What the two tests of a run open together.
static OPENED: Opened = Opened::new();
/// What the two tests of the cached walks open together.
static OPENED_FOR_CACHED_WALKS: Opened = Opened::new();

/// The differences of a broken model whose traces all leave the system after `action`, each in one of `found`: a
/// field, its value in the model, and its value in the system.
fn differences_after(action: &str, found: &[(&'static str, &str, &str)]) -> Differences {
  let found = found.iter().map(|(field, model, system)| (*field, model.to_string(), system.to_string()));
  Differences::from([(action.to_string(), found.collect())])
}

/// Replays the walks of `step`, whose outgoing connections go to `server`. Returns the actions taken, and where
/// the selector leaves the model.
fn replay(
  step: &str,
  mode: ReplayMode,
  server: &Rc<Server>,
  opened: &'static Opened,
) -> (BTreeSet<String>, Differences) {
  let mutant = step.strip_prefix("mutantStep").map(|name| format!("mutant{name}"));
  let driver = RealSelector::new(server, opened, mutant);
  let (trail, taken) = driver.notes();
  let (samples, steps) = WALKS;
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x10".to_string(),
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

fn assert_matches_the_model(mode: ReplayMode, opened: &'static Opened) {
  let server = Rc::new(Server::open(opened));
  let mut taken = BTreeSet::new();
  for step in ["step", "connectedStep"] {
    let (actions, differences) = replay(step, mode, &server, opened);
    assert!(differences.is_empty(), "the selector left the model in {step}: {differences:#?}");
    taken.extend(actions);
  }
  let actions = [
    "init",
    "bind",
    "bindTaken",
    "arrive",
    "accept",
    "acceptNow",
    "cancelAccept",
    "adopt",
    "waitForRead",
    "waitForWrite",
    "stopReading",
    "takeBytes",
    "peerSends",
    "peerEnds",
    "peerResets",
    "close",
    "abort",
    "closeListener",
    "shutDown",
    "bindAfterEnd",
    "openDatagrams",
    "closeDatagrams",
    "openDatagramsAfterEnd",
    "connectClient",
    "finishClientAgain",
    "closeClient",
    "connectClientAfterEnd",
    "openSelectorAgain",
  ];
  assert_eq!(taken, actions.map(str::to_owned).into(), "each action is taken");
  assert_keeps_the_budget(opened);
}

/// The selector leaves each broken model at the broken step and nowhere else. The first value is the one of
/// the model.
fn assert_rejects_each_broken_model(mode: ReplayMode, opened: &'static Opened) {
  let server = Rc::new(Server::open(opened));
  for (mutant, found) in [
    ("mutantKeepWaiting", &[("told", "ReadReady, ReadReady", "ReadReady")][..]),
    ("mutantReadAfterStop", &[("told", "ReadReady", "")]),
    ("mutantCloseBeforeCancel", &[("told", "ListenerClosed, AcceptCancelled", "AcceptCancelled, ListenerClosed")]),
    ("mutantKeepUntaken", &[("farewell", "NothingFound", "FoundEnd")]),
    ("mutantAbortGently", &[("farewell", "FoundEnd", "FoundReset")]),
    (
      "mutantLeaveConnection",
      &[("farewell", "NothingFound", "FoundEnd"), ("told", "ListenerClosed", "ListenerClosed, ConnectionClosed")],
    ),
    ("mutantTellBetweenCloses", &[("left open", "true", "false")]),
    ("mutantConnectTwice", &[("told", "ClientConnected", "ClientConnectFailed")]),
    ("mutantOpenAfterEnd", &[("refusal", "NotRefused", "SelectorEnded"), ("told", "DatagramsBound", "")]),
    ("mutantOpenBeforeAsking", &[("refusal", "AddressInUse", "SelectorEnded")]),
    ("mutantReplaceSelector", &[("refusal", "NotRefused", "SelectorInUse")]),
  ] {
    let step = mutant.replacen("mutant", "mutantStep", 1);
    let (_, differences) = replay(&step, mode, &server, opened);
    assert_eq!(differences, differences_after(mutant, found), "{step}: where the selector leaves the model");
  }
  assert_keeps_the_budget(opened);
}

/// The two tests of a pass count together, so the one that ends last sees the sum.
fn assert_keeps_the_budget(opened: &Opened) {
  eprintln!("until now {opened}");
  opened.assert_at_most(2_500, 800, 600);
}

/// A selector that tells of its datagram socket before it closes its listener is caught.
#[test]
fn notices_a_listener_that_is_open_when_the_end_is_told() {
  let watch = Watch::default();
  let listener = TcpListener::bind(ANY).expect("a free port");
  watch.listens(Some(listener.local_addr().expect("a bound socket")));
  let closed = IoEvent::Closed { key: ChannelKey::new(SELECTOR, 0, 0) };
  watch.hears(&closed);
  assert!(!watch.take_left_open(), "the selector goes on");
  watch.expects_the_end();
  watch.hears(&closed);
  assert!(watch.take_left_open(), "the listener is open");

  drop(listener);
  watch.expects_the_end();
  watch.hears(&closed);
  assert!(!watch.take_left_open(), "the listener is closed");
}

/// A connection keeps the address of its listener when that is closed, and the host keeps it for a peer that stays.
#[test]
fn takes_no_connection_for_a_listener_that_is_open() {
  let watch = Watch::default();
  let listener = TcpListener::bind(ANY).expect("a free port");
  let address = listener.local_addr().expect("a bound socket");
  let _peer = TcpStream::connect(address).expect("the address listens");
  let (connection, _) = listener.accept().expect("the connection is there");
  // Linux finds the address in use now when a socket binds to it, for as long as it keeps the connection.
  SockRef::from(&connection).set_reuse_address(false).expect("an open socket");
  watch.listens(Some(address));
  let is_left_open = || {
    watch.expects_the_end();
    watch.hears(&IoEvent::Closed { key: ChannelKey::new(SELECTOR, 0, 0) });
    watch.take_left_open()
  };
  assert!(is_left_open(), "the listener is open");
  drop(listener);
  assert!(!is_left_open(), "only the connection is open");
  drop(connection);
  assert!(!is_left_open(), "the peer has not closed its side");
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_selector_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run(), &OPENED);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_io_selector_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run(), &OPENED);
}

#[test]
fn std_io_selector_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache, &OPENED_FOR_CACHED_WALKS);
}

#[test]
fn std_io_selector_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache, &OPENED_FOR_CACHED_WALKS);
}
