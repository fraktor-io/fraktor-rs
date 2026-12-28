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

//! The behaviour of `TcpConnectionSpec.scala` and `TcpSpec.scala` that the port shows.

use std::{
  net::SocketAddr,
  sync::{atomic::Ordering, mpsc},
  thread,
  time::Duration,
};

use fraktor_stream_adaptor_tokio::tcp::{TokioEstablishedTcpConnection, TokioTcpConnection, TokioTcpListener};
use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  IoErrorKind,
};
use tokio::{runtime::Builder, sync::mpsc::unbounded_channel, time::timeout};

use crate::scene::{loopback, wait, PeerView, Scene, BIG};

fn is_error(event: &TcpConnectionEvent) -> bool {
  matches!(event, TcpConnectionEvent::ErrorClosed(_))
}

/// Registers a stream, and returns its connection with the next event of it.
fn stream(established: TokioEstablishedTcpConnection) -> impl AsyncFnMut(Option<&[u8]>) -> TcpConnectionEvent {
  let (woken, mut wake_ups) = unbounded_channel();
  let mut port: Option<TokioTcpConnection> = None;
  established.register(|connection| port = Some(connection), move || woken.send(()).unwrap_or_default());
  let mut port = port.expect("attached connection");
  async move |written| {
    match written {
      | Some(bytes) => port.write(bytes.to_vec()).expect("write"),
      | None => port.resume_reading(),
    }
    timeout(wait(), wake_ups.recv()).await.expect("wake-up in time").expect("live connection");
    port.poll_event().expect("an event for each wake-up")
  }
}

// `TcpSpec.scala:106-126`
#[test]
fn both_sides_exchange_bytes() {
  let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("runtime");
  runtime.block_on(async {
    let listener = TokioTcpListener::bind(loopback(), 8).await.expect("bind");
    assert_ne!(listener.local_address().port(), 0);
    let outgoing = TokioEstablishedTcpConnection::connect(listener.local_address(), None, Some(wait()));
    let outgoing = outgoing.await.expect("connect");
    let incoming = listener.accept().await.expect("accept");
    assert_eq!(outgoing.remote_address(), listener.local_address());
    assert_eq!(outgoing.local_address(), incoming.remote_address());
    assert_eq!(incoming.local_address(), listener.local_address());
    // Connections outlive the listener (`TcpSpec.scala:729-733`).
    drop(listener);
    let (mut client, mut server) = (stream(outgoing), stream(incoming));
    assert_eq!(client(Some(b"ping")).await, TcpConnectionEvent::WriteAck);
    assert_eq!(server(None).await, TcpConnectionEvent::Received(b"ping".to_vec()));
    assert_eq!(server(Some(b"pong")).await, TcpConnectionEvent::WriteAck);
    assert_eq!(client(None).await, TcpConnectionEvent::Received(b"pong".to_vec()));
  });
}

// `TcpConnectionSpec.scala:387-425`
#[test]
fn a_connection_reads_only_when_it_is_asked() {
  let mut scene = Scene::new();
  scene.peer_sends(b"first");
  scene.tick();
  assert!(scene.received.is_empty() && scene.reports.is_empty(), "nobody asked");
  scene.resume();
  assert!(scene.settle(|scene| scene.received.len() == 1));
  scene.peer_sends(b"second");
  scene.tick();
  assert_eq!(scene.received, [b"first".to_vec()], "one `Received` for each request");
  scene.resume();
  assert!(scene.settle(|scene| scene.received.len() == 2));
  assert_eq!(scene.received[1], b"second");
  assert_eq!(scene.wake_ups.load(Ordering::Relaxed), 2);
}

// `TcpConnectionSpec.scala:313-361`: the second write fails, and the first one goes on. The runtime
// has one thread, so a write that blocked it would also stop the test.
#[test]
fn a_write_waits_for_the_peer_and_admits_no_second_one() {
  let mut scene = Scene::new();
  scene.write(BIG);
  scene.tick();
  scene.write(1);
  scene.write(0);
  assert_eq!((scene.accepted, scene.refused, scene.acks), (1, 2, 0));
  scene.peer_sends(b"other direction");
  scene.resume();
  assert!(scene.settle(|scene| scene.received.len() == 1), "reading goes on beside the write");
  assert_eq!(scene.acks, 0);
  assert!(scene.settle(|scene| {
    scene.peer_reads();
    scene.peer_received == BIG && scene.acks == 1
  }));
  scene.write(0);
  assert!(scene.settle(|scene| scene.acks == 2), "`TcpConnectionSpec.scala:236-242`");
}

// `TcpConnectionSpec.scala:523-556`, `TcpSpec.scala:175-207`
#[test]
fn a_half_close_finishes_the_write_and_keeps_reading() {
  let mut scene = Scene::new();
  scene.write(BIG);
  scene.close(TcpCloseCommand::ConfirmedClose);
  scene.tick();
  assert_eq!(scene.acks, 0);
  assert!(scene.settle(|scene| {
    scene.peer_reads();
    scene.peer_view == PeerView::Ended && scene.acks == 1
  }));
  assert_eq!(scene.peer_received, BIG);
  scene.peer_sends(b"late answer");
  scene.resume();
  assert!(scene.settle(|scene| scene.received.len() == 1));
  assert!(scene.reports.is_empty());
  scene.peer_ends();
  scene.resume();
  assert!(scene.settle(|scene| !scene.reports.is_empty()));
  assert_eq!(scene.reports, [TcpConnectionEvent::ConfirmedClosed]);
}

// `TcpConnectionSpec.scala:569-603`
#[test]
fn a_connection_writes_on_after_the_end_of_the_peer() {
  for (command, last) in [
    (TcpCloseCommand::Close, TcpConnectionEvent::Closed),
    (TcpCloseCommand::ConfirmedClose, TcpConnectionEvent::ConfirmedClosed),
  ] {
    let mut scene = Scene::new();
    scene.peer_ends();
    scene.resume();
    assert!(scene.settle(|scene| scene.reports == [TcpConnectionEvent::PeerClosed]));
    scene.write(4);
    scene.close(command);
    assert!(scene.settle(|scene| {
      scene.peer_reads();
      scene.reports.len() == 2 && scene.peer_view != PeerView::Open
    }));
    assert_eq!((scene.acks, scene.peer_received, scene.peer_view), (1, 4, PeerView::Ended));
    assert_eq!(scene.reports[1], last);
  }
}

// `TcpConnectionSpec.scala:427-476`
#[test]
fn an_abort_resets_the_peer() {
  let mut scene = Scene::new();
  scene.write(4);
  assert!(scene.settle(|scene| scene.acks == 1));
  scene.close(TcpCloseCommand::Abort);
  assert!(scene.settle(|scene| {
    scene.peer_reads();
    scene.peer_view != PeerView::Open && !scene.reports.is_empty()
  }));
  assert_eq!(scene.peer_view, PeerView::Reset);
  assert_eq!(scene.reports, [TcpConnectionEvent::Aborted]);
  let error = scene.port.as_mut().expect("port").write(vec![1]).expect_err("closed connection");
  assert_eq!(error.kind(), IoErrorKind::Closed);
}

// `TcpConnection.scala:317-319`. macOS sometimes loses the reset behind a full buffer, with any
// program, so this looks only for an ordinary end.
#[test]
fn an_abort_drops_the_write_in_flight() {
  let mut scene = Scene::new();
  let wake_up = scene.watch_wake_up();
  scene.write(BIG);
  scene.tick();
  scene.close(TcpCloseCommand::Abort);
  assert!(scene.settle(|scene| !scene.reports.is_empty()));
  assert_eq!((scene.acks, &scene.reports[..]), (0, &[TcpConnectionEvent::Aborted][..]));
  assert_eq!(wake_up.strong_count(), 0, "the task is gone");
  scene.peer_reads();
  assert_ne!(scene.peer_view, PeerView::Ended);
  assert!(scene.peer_received < BIG);
}

// `TcpConnectionSpec.scala:605-633`, `TcpSpec.scala:410-429`
#[test]
fn a_reset_of_the_peer_ends_a_read_and_a_write() {
  for is_reading in [true, false] {
    let mut scene = Scene::new();
    let wake_up = scene.watch_wake_up();
    if is_reading {
      scene.resume();
    } else {
      scene.write(BIG);
    }
    scene.tick();
    scene.peer_resets();
    assert!(scene.settle(|scene| !scene.reports.is_empty()));
    assert!(matches!(&scene.reports[..], [last] if is_error(last)), "{:?}", scene.reports);
    assert_eq!(scene.acks, 0);
    assert!(scene.settle(|_| wake_up.strong_count() == 0), "the task is gone");
  }
}

// `TcpConnection.scala:404-419`, `TcpConnection.scala:326-330`
/// Lets the stream leave a big write with a close behind it.
fn leave(command: TcpCloseCommand, is_reading: bool) -> Scene {
  let mut scene = Scene::new();
  if is_reading {
    scene.resume();
  }
  scene.write(BIG);
  scene.close(command);
  scene.tick();
  drop(scene.port.take());
  scene.tick();
  assert!(scene.has_task(), "the close waits for the write");
  scene
}

fn drain(scene: &mut Scene) {
  assert!(scene.settle(|scene| {
    scene.peer_reads();
    scene.peer_received == BIG
  }));
}

fn peer_view_becomes(scene: &mut Scene, view: PeerView) -> bool {
  scene.settle(|scene| {
    scene.peer_reads();
    scene.peer_view == view
  })
}

// `TcpConnection.scala:404-419`
#[test]
fn a_stream_that_leaves_without_a_close_resets_the_peer() {
  let mut scene = Scene::new();
  scene.tick();
  drop(scene.port.take());
  assert!(peer_view_becomes(&mut scene, PeerView::Reset));
  assert!(!scene.has_task());
}

#[test]
fn a_close_finishes_after_the_stream_has_left() {
  let mut scene = leave(TcpCloseCommand::Close, false);
  assert!(peer_view_becomes(&mut scene, PeerView::Ended));
  assert_eq!(scene.peer_received, BIG);
  assert!(!scene.has_task());
}

// The connection leaves the death pact with its stream at `TcpConnection.scala:326-330`, and then
// waits for the peer (`:340`). Only a requested read can tell it about the peer (`:151-155`).
#[test]
fn a_half_close_waits_for_the_peer_after_the_stream_has_left() {
  for (is_reading, ends) in [(true, true), (false, false)] {
    let mut scene = leave(TcpCloseCommand::ConfirmedClose, is_reading);
    assert!(peer_view_becomes(&mut scene, PeerView::Ended));
    assert_eq!(scene.peer_received, BIG);
    assert!(scene.has_task(), "the peer has not confirmed");
    scene.peer_ends();
    if ends {
      assert!(scene.settle(|scene| !scene.has_task()));
    } else {
      scene.tick();
      assert!(scene.has_task(), "nobody has asked for the end of the peer");
    }
  }
}

// The death pact does not come back once the write is done.
#[test]
fn a_stream_may_leave_a_half_close_whose_write_is_done() {
  let mut scene = Scene::new();
  scene.write(BIG);
  scene.close(TcpCloseCommand::ConfirmedClose);
  scene.tick();
  drain(&mut scene);
  assert!(peer_view_becomes(&mut scene, PeerView::Ended));
  drop(scene.port.take());
  scene.tick();
  assert!(scene.has_task());
}

// The system takes a small write at once, so the half-close finds none in flight.
#[test]
fn a_half_close_without_a_write_in_flight_ends_with_its_stream() {
  let mut scene = Scene::new();
  scene.write(4);
  scene.close(TcpCloseCommand::ConfirmedClose);
  drop(scene.port.take());
  assert!(scene.settle(|scene| !scene.has_task()));
}

// The end of the peer replaces the close (`TcpConnection.scala:320-325`), and the write goes on.
#[test]
fn a_peer_that_ends_after_the_stream_has_left_gets_the_whole_write_and_no_reset() {
  for command in [TcpCloseCommand::Close, TcpCloseCommand::ConfirmedClose] {
    let mut scene = leave(command, true);
    scene.peer_ends();
    scene.tick();
    drain(&mut scene);
    scene.tick();
    scene.peer_reads();
    assert_eq!(scene.peer_view, PeerView::Open, "{command:?}");
    assert!(scene.has_task(), "{command:?}");
  }
}

#[test]
fn a_half_close_does_not_hide_a_reset_of_the_peer() {
  let mut scene = Scene::new();
  scene.peer_resets();
  scene.tick();
  scene.close(TcpCloseCommand::ConfirmedClose);
  scene.tick();
  assert!(scene.reports.is_empty(), "{:?}", scene.reports);
  scene.resume();
  assert!(scene.settle(|scene| !scene.reports.is_empty()));
  assert!(matches!(&scene.reports[..], [last] if is_error(last)), "{:?}", scene.reports);
}

#[test]
fn a_runtime_that_stops_ends_the_connection() {
  let mut scene = Scene::new();
  let wake_up = scene.watch_wake_up();
  drop(scene.runtime.take());
  assert_eq!(wake_up.strong_count(), 0);
  let last = scene.port.as_mut().expect("port").poll_event().expect("last event");
  assert!(is_error(&last), "{last:?}");
}

// `TcpSpec.scala:162-173`, `TcpSpec.scala:696-727`
#[test]
fn a_failed_bind_and_a_failed_connect_name_the_address() {
  let runtime = Builder::new_current_thread().enable_all().build().expect("runtime");
  runtime.block_on(async {
    let listener = TokioTcpListener::bind(loopback(), 1).await.expect("bind");
    let address = listener.local_address();
    let taken = TokioTcpListener::bind(address, 1).await.expect_err("address in use");
    assert!(taken.message().contains(&address.to_string()), "{taken}");
    drop(listener);
    let refused = TokioEstablishedTcpConnection::connect(address, None, None).await.expect_err("no listener");
    assert!(refused.message().contains(&address.to_string()), "{refused}");
    let expired = TokioEstablishedTcpConnection::connect(address, None, Some(Duration::ZERO)).await;
    assert!(expired.is_err());
    let rebound = TokioTcpListener::bind(address, 1).await.expect("the drop has unbound the address");
    drop(rebound);
  });
}

// A connection that no stream registers must not stay open for the peer.
#[test]
fn an_established_connection_without_a_stream_resets_the_peer() {
  let (address, peer) = mpsc::channel::<SocketAddr>();
  let (connected, is_connected) = mpsc::channel();
  let client = thread::spawn(move || {
    let address = peer.recv().expect("address");
    let runtime = Builder::new_current_thread().enable_all().build().expect("runtime");
    runtime.block_on(async {
      let established = TokioEstablishedTcpConnection::connect(address, Some(loopback()), None).await;
      let mut client = stream(established.expect("connect"));
      connected.send(()).expect("server");
      client(None).await
    })
  });
  let runtime = Builder::new_current_thread().enable_all().build().expect("runtime");
  runtime.block_on(async {
    let listener = TokioTcpListener::bind(loopback(), 1).await.expect("bind");
    address.send(listener.local_address()).expect("client");
    let accepted = timeout(wait(), listener.accept()).await.expect("in time").expect("accept");
    // A reset during the connect would fail the connect instead.
    is_connected.recv_timeout(wait()).expect("connected client");
    drop(accepted);
  });
  let last = client.join().expect("client");
  assert!(is_error(&last), "{last:?}");
}
