// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Runs the server and the client of `stream_tcp_echo` over a free loopback port
//! (`StreamTcpDocSpec.scala:49-68`).

use std::{
  io::{ErrorKind, Read},
  net::{Ipv4Addr, TcpListener, TcpStream},
  sync::Arc,
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, bytes::byte_string::ByteString};
use fraktor_examples::{
  stream_io_support::StreamHost,
  stream_tcp_echo::{EchoConnection, EchoFlows, LoopbackSocket},
};
use fraktor_stream_kernel::kernel::{error::StreamError, framing::FramingError};
use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  IoErrorKind, PortIoError,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn host(name: &str) -> StreamHost {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  StreamHost::new(ActorSystem::new(name, Arc::new(ChannelBoundary::new())), limit).expect("stream supervisor")
}

/// Sends `chunks`, and returns the end of the server, the end of the client, and the answers.
fn exchange(name: &str, chunks: &[&str]) -> ([Result<(), StreamError>; 2], Vec<String>) {
  let mut host = host(name);
  let chunks = chunks.iter().map(|chunk| ByteString::from_string(chunk)).collect();
  let connection = EchoConnection::open(&mut host, chunks).expect("a loopback connection");
  let ends = connection.finish(&mut host).expect("both sides end in time");
  (ends, connection.answers())
}

#[test]
fn the_server_answers_each_line_and_both_sides_complete() {
  let ([server, client], answers) = exchange("Echo", &["Hello wor", "ld\nWhat a lovely", " day\n"]);

  assert!(server.is_ok(), "server: {server:?}");
  assert!(client.is_ok(), "client: {client:?}");
  assert_eq!(answers, ["Hello world!!!", "What a lovely day!!!"]);
}

#[test]
fn many_lines_return_in_order() {
  let lines: Vec<_> = (0..5_000).map(|line| format!("line {line}\n")).collect();
  let ([server, client], answers) = exchange("ManyLines", &lines.iter().map(String::as_str).collect::<Vec<_>>());

  assert!(server.is_ok(), "server: {server:?}");
  assert!(client.is_ok(), "client: {client:?}");
  assert_eq!(answers, lines.iter().map(|line| line.replace('\n', "!!!")).collect::<Vec<_>>());
}

#[test]
fn a_line_longer_than_the_maximum_fails_the_server_without_an_answer() {
  let ([server, _], answers) = exchange("LongLine", &["x".repeat(300).as_str()]);

  let error = server.expect_err("the line is too long");
  assert!(error.downcast_ref::<FramingError>().is_some(), "expected a framing error, got: {error}");
  assert_eq!(answers, Vec::<String>::new());
}

#[test]
fn a_client_that_closes_inside_a_line_still_gets_the_answer() {
  let ([server, client], answers) = exchange("OpenLine", &["complete\n", "no line feed"]);

  assert!(server.is_ok(), "server: {server:?}");
  assert!(client.is_ok(), "client: {client:?}");
  assert_eq!(answers, ["complete!!!", "no line feed!!!"]);
}

#[test]
fn a_client_that_closes_at_once_gets_no_answer() {
  let ([server, client], answers) = exchange("NoLine", &[]);

  assert!(server.is_ok(), "server: {server:?}");
  assert!(client.is_ok(), "client: {client:?}");
  assert_eq!(answers, Vec::<String>::new());
}

#[test]
fn a_refused_connection_fails_the_client() {
  let mut host = host("Refused");
  let client = EchoFlows::client(vec![ByteString::from_string("lost\n")]).expect("a graph");
  let (connection, answers) = host.run(&client).expect("a stream");
  connection.fail_connect(PortIoError::new(IoErrorKind::Other, "connection refused"));

  let error = host.wait_for(|| answers.end()).expect("in time").expect_err("no connection");
  let cause = error.downcast_ref::<PortIoError>().map(PortIoError::message);
  assert_eq!(cause, Some("connection refused"), "got: {error}");
  assert_eq!(answers.elements(), Vec::<String>::new());
}

/// A socket and the plain stream of its peer, whose reads fail after a time limit.
fn connected() -> (LoopbackSocket, TcpStream) {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
  let stream = TcpStream::connect(listener.local_addr().expect("an address")).expect("a connection");
  let (peer, _) = listener.accept().expect("a peer");
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  peer.set_read_timeout(Some(limit)).expect("a timeout");
  (LoopbackSocket::new(stream).expect("a socket"), peer)
}

/// The kind of the error that refuses a write.
fn refusal(socket: &mut LoopbackSocket) -> IoErrorKind {
  socket.write(b"late".to_vec()).expect_err("no write after a close command").kind()
}

#[test]
fn an_abort_drops_the_write_and_resets_the_peer() {
  let (mut socket, mut peer) = connected();
  socket.write(b"dropped".to_vec()).expect("an open connection");
  socket.close(TcpCloseCommand::Abort);
  assert_eq!(refusal(&mut socket), IoErrorKind::Other, "a reset is no ordinary close");
  socket.resume_reading();

  assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::Aborted));
  assert_eq!(socket.poll_event(), None);
  assert_eq!(refusal(&mut socket), IoErrorKind::Other, "the reset outlasts its event");
  let error = peer.read(&mut [0; 16]).expect_err("neither bytes nor an ordinary end");
  assert_eq!(error.kind(), ErrorKind::ConnectionReset);
}

#[test]
fn a_graceful_close_sends_the_write_and_ends_the_output() {
  let (mut socket, mut peer) = connected();
  socket.write(b"sent".to_vec()).expect("an open connection");
  socket.close(TcpCloseCommand::Close);
  assert_eq!(refusal(&mut socket), IoErrorKind::Closed);

  assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::WriteAck));
  assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::Closed));
  assert_eq!(socket.poll_event(), None);
  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, b"sent");
}

#[test]
fn an_abort_overrides_a_graceful_close_that_still_waits() {
  for command in [TcpCloseCommand::Close, TcpCloseCommand::ConfirmedClose] {
    let (mut socket, mut peer) = connected();
    socket.write(b"dropped".to_vec()).expect("an open connection");
    socket.close(command);
    socket.close(TcpCloseCommand::Abort);

    assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::Aborted), "after {command:?}");
    let error = peer.read(&mut [0; 16]).expect_err("neither bytes nor an ordinary end");
    assert_eq!(error.kind(), ErrorKind::ConnectionReset, "after {command:?}");
  }
}

#[test]
fn a_later_close_does_not_turn_an_abort_into_an_ordinary_end() {
  for command in [TcpCloseCommand::Close, TcpCloseCommand::ConfirmedClose] {
    let (mut socket, _peer) = connected();
    socket.close(TcpCloseCommand::Abort);
    socket.close(command);

    assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::Aborted), "before {command:?}");
    assert_eq!(socket.poll_event(), None);
  }
}

#[test]
fn an_abort_after_the_end_of_a_close_does_not_reset_the_peer() {
  let (mut socket, mut peer) = connected();
  socket.write(b"sent".to_vec()).expect("an open connection");
  socket.close(TcpCloseCommand::Close);
  assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::WriteAck));
  assert_eq!(socket.poll_event(), Some(TcpConnectionEvent::Closed));
  socket.close(TcpCloseCommand::Abort);

  assert_eq!(socket.poll_event(), None);
  assert_eq!(refusal(&mut socket), IoErrorKind::Closed);
  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, b"sent");
}

/// The model of the socket leaves out a write that fills the buffers of the platform.
#[test]
fn a_close_waits_for_a_write_that_the_peer_holds_up() {
  const SIZE: usize = 32 * 1024 * 1024;
  let (mut socket, mut peer) = connected();
  socket.write(vec![7; SIZE]).expect("an open connection");
  socket.close(TcpCloseCommand::Close);
  assert_eq!(socket.poll_event(), None, "the peer has read nothing yet");

  let reader = thread::spawn(move || {
    let mut received = Vec::new();
    peer.read_to_end(&mut received).map(|_| received.len())
  });
  let mut events = Vec::new();
  while !reader.is_finished() {
    events.extend(socket.poll_event());
    thread::yield_now();
  }
  events.extend(socket.poll_event());

  assert_eq!(reader.join().expect("no panic").expect("the end of the output"), SIZE);
  assert_eq!(events, [TcpConnectionEvent::WriteAck, TcpConnectionEvent::Closed]);
}
