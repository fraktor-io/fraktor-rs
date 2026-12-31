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

//! The requests that a registration stands for. The socket is not one of the Internet.

use std::net::{Ipv4Addr, SocketAddr};

use fraktor_actor_domain::io::{ConnectWait, SelectorRequests};
use fraktor_actor_port::io::ids::OperationId;
use fraktor_actor_port::io::options::SocketOptions;

use super::Registration;
use crate::io::selector::SocketCell;
use crate::io::unix_pair_test::pair;

#[test]
fn shows_each_request_that_it_has() {
  let socket = SocketCell::new(pair().0);
  let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 1));
  let op = OperationId::new(7);
  for connect in [ConnectWait::NoConnect, ConnectWait::Unasked, ConnectWait::Asked] {
    for bits in 0..8 {
      let [accept, read, write] = [1, 2, 4].map(|bit| bits & bit != 0);
      let mut registration = Registration::connecting(socket.clone(), op, remote, SocketOptions::default());
      match (connect, &mut registration.connecting) {
        | (ConnectWait::Unasked, Some(connecting)) => connecting.op = None,
        | (ConnectWait::NoConnect, connecting) => *connecting = None,
        | _ => {},
      }
      registration.accept = accept.then_some(op);
      registration.read = read.then_some(op);
      registration.write = write.then_some(op);
      assert_eq!(registration.requests(), SelectorRequests { connect, accept, read, write });
    }
  }
}
