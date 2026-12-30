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

//! Port of `CapacityLimitSpec`.

mod support {
  mod tcp_failure;
  mod tcp_net;
  mod tcp_setup;
  mod tcp_sides;
  pub(super) use tcp_failure::expect_failure;
  pub(super) use tcp_net::TcpNet;
  pub(super) use tcp_setup::{address, bind, expect_connected, wait, TcpSetup};
}

use std::num::NonZeroU32;

use fraktor_actor_kernel::kernel::{
  io::tcp::protocol::{Bind, Connect, TcpCommand},
  io::tcp::TcpSettings,
  message::Message,
};

use support::{address, bind, expect_failure, TcpNet, TcpSetup};

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala
// - "The TCP transport implementation should reply with CommandFailed to a Bind or Connect command if
//   max-channels capacity has been reached"
#[test]
fn a_bind_or_connect_fails_once_max_channels_is_reached() {
  let mut setup = TcpSetup::new("CapacityLimitSpec", TcpSettings::new().with_max_channels(NonZeroU32::new(4)));
  setup.bind_server();
  let _sides = setup.establish();

  // A listener, a server connection and a client connection are registered.
  let mut commander = setup.probe();
  let io = setup.io.clone();
  bind(&io, &mut commander, Bind::new(setup.bind_handler.ref_handle(), address(4712)));

  for command in [
    TcpCommand::Bind(Bind::new(setup.bind_handler.ref_handle(), address(4713))),
    TcpCommand::Connect(Connect::new(setup.endpoint)),
  ] {
    let command = Message::new(command);
    commander.send(&io, command.clone());
    let failed = expect_failure(&mut commander);
    assert!(failed.command().is_same_object(&command), "{failed} has another command");
    assert_eq!(failed.cause(), None);
  }
  assert_eq!(open_sockets(&setup.net), 4, "a refused command opens no socket");
  setup.spec.terminate();
}

fn open_sockets(net: &TcpNet) -> usize {
  net.state().sockets.iter().filter(|socket| !socket.is_closed).count()
}
