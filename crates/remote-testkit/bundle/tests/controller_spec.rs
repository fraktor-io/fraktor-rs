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

//! Port of `ControllerSpec.scala`, and the settings of the test conductor.

mod support {
  mod fixture;

  pub(super) use fixture::{done, node, role, Fixture};
}

mod controller {
  mod restart_test;
  mod settings_test;
}

use std::{
  collections::BTreeSet,
  io::ErrorKind,
  net::{Ipv4Addr, SocketAddr, TcpListener},
};

use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_remote_testkit::testconductor::{
  controller::{Controller, ControllerBindError, ControllerQuery},
  messages::ToClient,
  RoleName,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

use crate::support::{done, node, role, Fixture};

/// "publish its nodes" (`ControllerSpec.scala:43-52`).
#[test]
fn publish_its_nodes() {
  let mut spec = FraktorSpec::new("ControllerSpec");
  let props = spec.controller_props(1);
  let c = spec.system_mut().actor_of(props);
  for name in ["a", "b"] {
    spec.tell(&c, node(name, spec.test_actor()));
    assert_eq!(spec.expect_msg_type::<ToClient>(), done());
  }
  spec.tell(&c, ControllerQuery::GetNodes);
  assert_eq!(spec.expect_msg_type::<BTreeSet<RoleName>>(), BTreeSet::from([role("a"), role("b")]));
  spec.finish(&c);
}

/// "reply with the actually bound socket address" (`ControllerSpec.scala:54-60`). The socket is
/// free again once the controller has stopped (`Conductor.scala:540-542`).
#[test]
fn reply_with_the_actually_bound_socket_address() {
  let mut spec = FraktorSpec::new("ControllerSpec");
  let props = spec.controller_props(1);
  let c = spec.system_mut().actor_of(props);
  spec.tell(&c, ControllerQuery::GetSockAddr);
  let address = spec.expect_msg_type::<SocketAddr>();
  assert_ne!(address.port(), 0);
  assert_eq!(TcpListener::bind(address).expect_err("the controller listens").kind(), ErrorKind::AddrInUse);
  spec.finish(&c);
  TcpListener::bind(address).expect("the controller has closed its socket");
}

/// "reply with failure when the conductor port cannot be bound" (`ControllerSpec.scala:62-79`).
#[test]
fn reply_with_failure_when_the_conductor_port_cannot_be_bound() {
  let mut spec = FraktorSpec::new("ControllerSpec");
  let held = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
  let address = held.local_addr().expect("a bound socket");
  let props = Controller::props(1, address, spec.settings());
  let c = spec.system_mut().actor_of(props);
  // The second query comes after the failed bind as well.
  let failures = [(); 2].map(|()| {
    spec.tell(&c, ControllerQuery::GetSockAddr);
    let status = spec.expect_msg_type::<Status>();
    let cause = status.cause().expect("a failure").downcast_ref::<ControllerBindError>().cloned();
    cause.expect("a failed bind")
  });
  assert_eq!((failures[0].kind, failures[0].address), (ErrorKind::AddrInUse, address));
  assert_eq!(failures[0], failures[1]);
  spec.finish(&c);
}
