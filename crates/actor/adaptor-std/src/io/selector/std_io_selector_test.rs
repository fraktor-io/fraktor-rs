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

//! Options of an accepted connection that the host refuses.

use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::time::Duration;

use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::errors::{IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::{SocketOptions, TcpSocketOption};
use fraktor_actor_port::io::requests::{Interest, ListenRequest};
use fraktor_actor_port::io::{IoEvent, IoEventSink, IoSelector};
use socket2::SockRef;

use super::StdIoSelector;
use crate::io::tcp::{self, StdAcceptedStream};
use crate::io::unix_pair_test::wait_for;
use crate::tests::dilated;

const ID: SelectorId = SelectorId::new(1);

/// A sink that hands each event to the test.
struct Told(Sender<IoEvent>);

impl IoEventSink for Told {
  fn post(&self, event: IoEvent) {
    self.0.send(event).expect("the test listens");
  }
}

/// Darwin configures no socket whose peer has gone, so an option of an adopted socket fails there.
#[test]
fn leaves_nothing_of_a_connection_whose_option_fails() {
  let (sender, told) = channel();
  let selector = StdIoSelector::open(ID, Box::new(Told(sender))).expect("a selector opens");
  let local = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
  let (listener, address) =
    tcp::listen(&ListenRequest { local, backlog: 1, options: SocketOptions::default() }).expect("a free port");
  let peer = TcpStream::connect(address).expect("the address listens");
  let readable = Readiness { read: true, write: false };
  wait_for(&listener, readable);
  let stream = StdAcceptedStream::accept(&listener).expect("the connection is there");

  SockRef::from(&peer).set_linger(Some(Duration::ZERO)).expect("an open socket");
  drop(peer);
  // The peer has sent nothing, so only its reset makes the connection readable.
  wait_for(&stream.socket, readable);

  let (key, options) = (ChannelKey::new(ID, 0, 0), [TcpSocketOption::KeepAlive(true)].into_iter().collect());
  let Err(error) = selector.adopt(key, OperationId::new(0), Box::new(stream), options) else {
    panic!("the peer has gone")
  };
  assert_eq!(error.phase(), IoPhase::Configure);
  let error = selector.set_interest(key, Interest::Read, None).expect_err("nothing is left of it");
  assert_eq!(error.kind(), IoErrorKind::Closed);
  selector.shutdown();
  let end = told.recv_timeout(dilated(Duration::from_secs(10)));
  assert_eq!(end, Err(RecvTimeoutError::Disconnected), "the selector ends and tells of nothing");
}
