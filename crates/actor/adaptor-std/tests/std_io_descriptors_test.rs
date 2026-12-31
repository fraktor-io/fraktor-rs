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

//! No socket is left when the selectors have ended. The only test of its process, because it counts the
//! descriptors of the process.
#![cfg(unix)]

mod std_io {
  mod bench;
  mod event_log;
  mod opened;
  mod selector_scene;

  pub(super) use bench::{read, Bench, ANY, SELECTOR};
  use event_log::EventLog;
  pub(super) use opened::Opened;
  pub(super) use selector_scene::{RealSelector, Server};
}
mod support {
  mod replay_trail;

  pub(super) use replay_trail::{Compared, Fields, Trail};
}
mod test_support;

use std::fs;
use std::rc::Rc;

use fraktor_actor_adaptor_std::io::udp::StdUdpTransport;
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, ListenRequest};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpTransport};
use fraktor_testkit_itf::replay::ItfRunner;
use quint_connect::runner::{Config, RunConfig};
use std_io::{read, Bench, Opened, RealSelector, Server, ANY, SELECTOR};

/// What the walks open.
static OPENED: Opened = Opened::new();

fn descriptors() -> usize {
  fs::read_dir("/dev/fd").expect("the host lists the descriptors").count()
}

fn use_tcp() {
  let bench = Bench::tcp();
  let (key, listener, address) = bench.listen(ANY);
  let (client_key, mut client) = bench.connect(address);
  let (server_key, _server) = bench.accept(key, listener.as_ref());
  bench.close(server_key, CloseMode::Abort);
  assert!(read(&bench, client_key, client.as_mut()).is_err(), "a reset");
  bench.is_quiet();
  let request = ListenRequest { local: address, backlog: 1, options: SocketOptions::default() };
  assert!(bench.selector.bind(bench.key(), bench.op(), request).is_err(), "the address is in use");
  let (_, _untaken) = bench.connect(address);
  listener.accept(bench.op(), AcceptMode::Wait).expect("the listener is open");
  bench.log.next();
  bench.selector.shutdown();
  bench.has_ended();
}

fn use_udp() {
  let transport = StdUdpTransport::new();
  let bench = Bench::open(|sink| transport.open_selector(SELECTOR, sink).expect("a selector opens"), |_, _| {});
  for request in
    [UdpOpenRequest::Bind { local: ANY, options: vec![] }, UdpOpenRequest::SimpleSender { options: vec![] }]
  {
    transport.open(bench.key(), bench.op(), request).expect("a socket");
  }
  bench.selector.shutdown();
  bench.has_ended();
}

/// Plays each walk that keeps to the model, which ends its selector in every state that the model has.
fn play_walks() {
  let server = Rc::new(Server::open(&OPENED));
  for step in ["step", "connectedStep"] {
    let driver = RealSelector::new(&server, &OPENED, None);
    let (trail, _) = driver.notes();
    let config = Config {
      test_name: format!("std_io_selector_boundary::{step}"),
      gen_config: RunConfig {
        spec: "specs/boundary/std_io_selector_boundary.qnt".to_string(),
        main: Some("std_io_selector_boundary".to_string()),
        init: None,
        step: Some(step.to_string()),
        max_samples: Some(40),
        max_steps: Some(25),
        seed: "0x10".to_string(),
      },
    };
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver).expect("the walks end");
    let (_, differences) = trail.borrow().outcome();
    assert!(differences.is_empty(), "the selector left the model in {step}: {differences:#?}");
  }
}

#[test]
fn leaves_no_descriptor() {
  use_tcp();
  use_udp();
  let before = descriptors();
  for _ in 0..20 {
    use_tcp();
    use_udp();
  }
  assert_eq!(descriptors(), before, "after the end of 40 selectors");
  play_walks();
  assert_eq!(descriptors(), before, "after the walks of the model");
  eprintln!("{before} descriptors before and after the walks, for which {OPENED}");
  OPENED.assert_at_most(600, 200, 150);
}
