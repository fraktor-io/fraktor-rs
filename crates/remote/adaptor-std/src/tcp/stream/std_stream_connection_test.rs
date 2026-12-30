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

use std::{
  env,
  io::{ErrorKind, Read},
  net::{Ipv4Addr, TcpListener},
  time::Instant,
};

use super::*;

/// The threads of a connection announce their events to nobody.
struct Unobserved;

impl RemoteTcpObserver for Unobserved {
  fn connected(&self, _: Box<dyn RemoteTcpConnectionPort>) {}

  fn connect_failed(&self, _: String) {}

  fn events_ready(&self) {}
}

fn patience() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|factor| factor.parse().ok()).unwrap_or(1.0);
  Duration::from_secs(10).mul_f64(factor)
}

fn sockets() -> (TcpStream, TcpStream) {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("listener");
  let peer = TcpStream::connect(listener.local_addr().expect("address")).expect("peer");
  peer.set_read_timeout(Some(patience())).expect("timeout");
  (listener.accept().expect("connection").0, peer)
}

/// What the peer reads before the reset.
fn bytes_before_the_reset(mut peer: TcpStream) -> Vec<u8> {
  let mut bytes = Vec::new();
  let error = peer.read_to_end(&mut bytes).expect_err("the peer sees an ordinary end");
  assert_eq!(error.kind(), ErrorKind::ConnectionReset, "{error}");
  bytes
}

/// `TcpConnection.scala:147,313-327`: nothing that waits behind an abort reaches the peer. The writer starts only
/// after the abort, so its commands are still in the queue.
fn abort_before_the_writer_runs(queued: Vec<Command>, abort: impl FnOnce(StdStreamConnection)) -> Vec<u8> {
  let (stream, peer) = sockets();
  let shared = Arc::new(Shared::new(stream, &(Arc::new(Unobserved) as Arc<dyn RemoteTcpObserver>)));
  let ((commands, written), (reads, _asked)) = (channel(), channel());
  let connection = StdStreamConnection {
    shared: Some(Arc::clone(&shared)),
    events: shared.events.receiver(),
    commands: Some(commands),
    reads: Some(reads),
  };
  for command in queued {
    connection.send(command);
  }
  abort(connection);
  write_all(&shared, &written);
  drop(shared);
  bytes_before_the_reset(peer)
}

#[test]
fn an_abort_discards_the_queued_commands() {
  let abort = |mut connection: StdStreamConnection| connection.close(ConnectionCloseCommand::Abort);
  assert_eq!(abort_before_the_writer_runs(vec![Command::Write(b"late".to_vec())], abort), b"");
  assert_eq!(abort_before_the_writer_runs(vec![Command::Close], abort), b"");
  assert_eq!(abort_before_the_writer_runs(vec![Command::ConfirmedClose], abort), b"");
}

#[test]
fn a_dropped_connection_discards_the_queued_commands() {
  assert_eq!(abort_before_the_writer_runs(vec![Command::Write(b"late".to_vec())], drop), b"");
  assert_eq!(abort_before_the_writer_runs(vec![Command::Close], drop), b"");
}

/// A write that is done, but whose `WriteAck` nobody has taken, does not turn the reset into an ordinary end.
#[test]
fn an_abort_after_a_finished_write_resets_the_connection() {
  let (stream, mut peer) = sockets();
  let observer: Arc<dyn RemoteTcpObserver> = Arc::new(Unobserved);
  let (mut connection, reader) = StdStreamConnection::open(stream, &observer).expect("open");
  connection.write(b"done".to_vec());
  let mut bytes = [0; 4];
  peer.read_exact(&mut bytes).expect("the bytes of the write");
  assert_eq!(&bytes, b"done");
  let started = Instant::now();
  while reader.shared.writing.load(Ordering::SeqCst) {
    assert!(started.elapsed() < patience(), "the write does not end");
    thread::yield_now();
  }
  connection.close(ConnectionCloseCommand::Abort);
  drop((connection, reader));
  assert_eq!(bytes_before_the_reset(peer), b"");
}

/// `TcpConnection.scala:341-343`: once it is open, only an abort makes the connection reset.
#[test]
fn an_open_connection_closes_in_the_ordinary_way() {
  let (stream, _peer) = sockets();
  reset_on_close(&stream);
  assert_eq!(SockRef::from(&stream).linger().expect("option"), Some(Duration::ZERO));
  let observer: Arc<dyn RemoteTcpObserver> = Arc::new(Unobserved);
  let (_connection, reader) = StdStreamConnection::open(stream, &observer).expect("open");
  assert_eq!(SockRef::from(&reader.shared.stream).linger().expect("option"), None);
}
