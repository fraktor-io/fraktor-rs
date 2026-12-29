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

//! The number of the clients has no limit, as in the `Set[NodeInfo]` of `Conductor.scala:555`.

use fraktor_remote_testkit::testconductor::messages::ToClient;
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::support::{done, node, BarrierFixture, Fixture};

/// More clients than a word has bits.
const CLIENTS: u32 = 70;

#[test]
fn more_than_64_clients_pass_a_barrier_together() {
  let mut spec = FraktorSpec::new("ManyClients");
  let barrier = spec.controller(CLIENTS);
  let mut clients: Vec<TestProbe> = (0..CLIENTS).map(|_| spec.probe()).collect();
  for (number, client) in clients.iter().enumerate() {
    spec.tell(&barrier, node(&format!("client-{number}"), client.ref_handle()));
  }
  for client in &mut clients {
    assert_eq!(client.expect_msg_type::<ToClient>(), done());
  }
  let (last, others) = clients.split_last_mut().expect("there are clients");
  for client in &*others {
    spec.enter(client, &barrier, "all");
  }
  spec.no_msg([&mut others[0], &mut *last]);
  spec.enter(last, &barrier, "all");
  for client in &mut clients {
    spec.passes("all", [client]);
  }
  spec.finish(&barrier);
}
