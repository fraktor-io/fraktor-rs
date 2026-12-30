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

//! Unit tests for [`ConnectionPhase`](super::ConnectionPhase).

use crate::io::tcp::{ConnectionEnd, ConnectionPhase, EndVerdict};

#[test]
fn a_connection_is_established_and_registered_once() {
  let mut phase = ConnectionPhase::Connecting;
  assert!(!phase.register());
  assert_eq!([phase.establish(), phase.establish()], [true, false]);
  assert_eq!([phase.register(), phase.register()], [true, false]);
  assert_eq!(phase, ConnectionPhase::Open);
}

#[test]
fn a_close_waits_for_the_write_and_an_abort_does_not() {
  let mut phase = ConnectionPhase::Open;
  assert_eq!(phase.end(ConnectionEnd::Close, true), EndVerdict::Drain);
  assert_eq!(phase.end(ConnectionEnd::Close, true), EndVerdict::Ignore);
  let mut drained = phase;
  assert_eq!((drained.drained(), drained), (Some(ConnectionEnd::Close), ConnectionPhase::Closing));
  assert_eq!(phase.end(ConnectionEnd::Abort, true), EndVerdict::CloseNow);
  assert_eq!(phase.drained(), None);
}

#[test]
fn the_end_of_the_peer_replaces_the_close() {
  let mut phase = ConnectionPhase::Draining(ConnectionEnd::Close);
  assert_eq!(phase.end(ConnectionEnd::Peer, true), EndVerdict::Drain);
  assert_eq!(phase.drained(), Some(ConnectionEnd::Peer));
}

#[test]
fn a_connection_that_closes_takes_nothing_more() {
  let mut phase = ConnectionPhase::AwaitingRegister;
  assert_eq!(phase.end(ConnectionEnd::Close, false), EndVerdict::CloseNow);
  assert_eq!(phase.end(ConnectionEnd::Abort, false), EndVerdict::Ignore);
  assert_eq!([phase.fail(), phase.establish(), phase.register()], [false; 3]);
}
