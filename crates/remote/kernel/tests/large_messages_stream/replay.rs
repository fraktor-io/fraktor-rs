// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay of `specs/interface/remote_large_message_stream_contract.qnt` on the queues of an
//! association (#2802).

use fraktor_remote_kernel::kernel::large_message::LargeMessageRouter;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

type Router = LargeMessageRouter<usize>;

struct Harness {
  router: Router,
  stream: u8,
  accepted: bool,
}

impl Harness {
  fn new() -> Self {
    let large = ["/user/large1", "/user/large2", "/user/large3", "/user/largeWildcard*"].map(String::from).to_vec();
    let router = Router::new(large, 1, 256 * 1024, 2 * 1024 * 1024).expect("the frame sizes of reference.conf");
    Self { router, stream: 0, accepted: false }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | init if init.starts_with("init") => *self = Self::new(),
      | "send" => {
        let (path, bytes) = (picks.get::<String>("path"), picks.get::<usize>("bytes"));
        self.stream = self.router.select_route(&path, 1).stream_id();
        self.accepted = self.router.enqueue(&path, 1, bytes, bytes).is_ok();
      },
      | "takeOrdinary" => assert!(self.router.poll_ordinary(0).is_some()),
      | "takeLarge" => assert!(self.router.poll_large().is_some()),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "s": {
      "stream": self.stream,
      "accepted": self.accepted,
      "ordinary": self.router.pending_ordinary(),
      "large": self.router.pending_large(),
    } })
  }
}

fn config(init: &str, max_samples: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_large_message_stream {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_large_message_stream_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(max_samples),
      max_steps: Some(12),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_large_message_stream_matches_quint_spec() {
  let (driver, log) = drive("init", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_large_message_stream_contract/init")
  } else {
    run_test(driver, config("init", 200))
  };
  let actions = log.assert_followed(outcome);
  assert_eq!(actions, ["init", "send", "takeLarge", "takeOrdinary"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at the first message the rule is about, and
/// only on what it governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_large_message_stream_rejects_each_mutant() {
  let route = ["s.stream", "s.accepted", "s.ordinary", "s.large"].as_slice();
  for (init, governed) in
    [("initSizeDecides", route), ("initNoWildcards", route), ("initSharedLimit", &["s.accepted", "s.ordinary"])]
  {
    let (driver, log) = drive(init, Harness::new());
    let entry_id = format!("remote_large_message_stream_contract/{init}");
    let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init, 200)) };
    log.assert_rejected(outcome, &["send"], governed);
  }
}
