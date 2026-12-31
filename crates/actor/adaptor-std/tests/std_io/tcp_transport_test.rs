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

//! `StdTcpTransport` on the loopback of the host.

use std::any::Any;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::panic::panic_any;
use std::sync::mpsc::channel;
use std::sync::{Arc, OnceLock};
#[cfg(target_vendor = "apple")]
use std::thread::sleep;
use std::time::Duration;

use super::{read, Bench, ANY};
use crate::test_support::dilated;
use fraktor_actor_adaptor_std::io::tcp::StdTcpTransport;
use fraktor_actor_port::io::errors::{IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId};
#[cfg(unix)]
use fraktor_actor_port::io::options::InetSocketOption;
use fraktor_actor_port::io::options::SocketOptions;
#[cfg(target_vendor = "apple")]
use fraktor_actor_port::io::options::TcpSocketOption;
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, ConnectRequest, FilePath, Interest, ListenRequest};
use fraktor_actor_port::io::{AcceptedTcpStream, IoEvent, TcpTransport};

fn peer(remote: SocketAddr) -> TcpStream {
  let stream = TcpStream::connect_timeout(&remote, dilated(Duration::from_secs(10))).expect("the address listens");
  stream.set_read_timeout(Some(dilated(Duration::from_secs(10)))).expect("a positive timeout");
  stream
}

/// What a peer finds at the end of its connection.
fn end_of(stream: &mut TcpStream) -> Result<usize, ErrorKind> {
  stream.read(&mut [0; 8]).map_err(|error| error.kind())
}

#[test]
fn carries_bytes_and_the_end_of_each_half() {
  let bench = Bench::tcp();
  let (listening, listener, address) = bench.listen(ANY);
  let (client_key, mut client) = bench.connect(address);
  let (server_key, mut server) = bench.accept(listening, listener.as_ref());

  assert_eq!(client.try_write(b"question").expect("there is room"), 8);
  assert_eq!(read(&bench, server_key, server.as_mut()), Ok(b"question".to_vec()));
  client.shutdown_write().expect("the connection is open");
  assert_eq!(read(&bench, server_key, server.as_mut()), Ok(Vec::new()), "the end of one half");
  assert_eq!(server.try_write(b"answer").expect("the other half is open"), 6);
  assert_eq!(read(&bench, client_key, client.as_mut()), Ok(b"answer".to_vec()));

  bench.close(server_key, CloseMode::Graceful);
  assert_eq!(read(&bench, client_key, client.as_mut()), Ok(Vec::new()));
  assert_eq!(server.try_read(&mut [0; 8]).expect_err("the socket is gone").kind(), IoErrorKind::Closed);
  bench.close(client_key, CloseMode::Graceful);
  bench.is_quiet();
}

#[test]
fn tells_of_a_readiness_once_and_only_who_waits() {
  let bench = Bench::tcp();
  let (listening, listener, address) = bench.listen(ANY);
  let mut peer = peer(address);
  let (key, mut stream) = bench.accept(listening, listener.as_ref());
  peer.write_all(b"1").expect("the connection is open");
  bench.is_quiet();
  bench.ready(key, Interest::Read);
  bench.is_quiet();
  bench.ready(key, Interest::Read);
  assert_eq!(stream.try_read(&mut [0; 8]).expect("the byte is still there"), 1);

  bench.selector.set_interest(key, Interest::Read, Some(bench.op())).expect("the channel is open");
  bench.selector.set_interest(key, Interest::Read, None).expect("the channel is open");
  // The thread takes the request back in its next round. A byte in this round may still be told of.
  bench.is_quiet();
  peer.write_all(b"2").expect("the connection is open");
  bench.ready(key, Interest::Write);
  bench.is_quiet();
}

/// The sink arms both directions on the thread of the selector, so the next round finds both ready.
#[test]
fn tells_of_a_write_before_a_read() {
  let (first, read, write) = (OperationId::new(100), OperationId::new(101), OperationId::new(102));
  let bench = Bench::calling_back(move |selector, event| {
    if let IoEvent::Ready { key, op, .. } = event {
      if *op == first {
        selector.set_interest(*key, Interest::Read, Some(read)).expect("the channel is open");
        selector.set_interest(*key, Interest::Write, Some(write)).expect("the channel is open");
      }
    }
  });
  let (listening, listener, address) = bench.listen(ANY);
  let mut peer = peer(address);
  let (key, _stream) = bench.accept(listening, listener.as_ref());
  peer.write_all(b"1").expect("the connection is open");
  bench.selector.set_interest(key, Interest::Read, Some(first)).expect("the channel is open");
  for (op, interest) in [(first, Interest::Read), (write, Interest::Write), (read, Interest::Read)] {
    assert_eq!(bench.log.next(), IoEvent::Ready { key, op, interest });
  }
}

#[test]
fn waits_for_room_when_the_peer_does_not_read() {
  let bench = Bench::tcp();
  let (listening, listener, address) = bench.listen(ANY);
  let mut peer = peer(address);
  let (key, mut stream) = bench.accept(listening, listener.as_ref());
  let block = vec![5; 1 << 16];
  let mut written = 0;
  let error = loop {
    match stream.try_write(&block) {
      | Ok(taken) => written += taken,
      | Err(error) => break error,
    }
  };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::WouldBlock, IoPhase::Write));
  let op = bench.op();
  bench.selector.set_interest(key, Interest::Write, Some(op)).expect("the channel is open");
  peer.read_exact(&mut vec![0; written]).expect("the bytes are on their way");
  assert_eq!(bench.log.next(), IoEvent::Ready { key, op, interest: Interest::Write });
}

#[test]
fn ends_a_connection_as_the_mode_says() {
  for (mode, end) in [(CloseMode::Graceful, Ok(0)), (CloseMode::Abort, Err(ErrorKind::ConnectionReset))] {
    let bench = Bench::tcp();
    let (listening, listener, address) = bench.listen(ANY);
    let mut peer = peer(address);
    let (key, _stream) = bench.accept(listening, listener.as_ref());
    bench.close(key, mode);
    assert_eq!(end_of(&mut peer), end, "{mode:?}");
    bench.selector.cancel_and_close(key, mode);
    bench.is_quiet();
  }
}

#[test]
fn tells_of_a_reset_as_a_readiness() {
  let bench = Bench::tcp();
  let (listening, listener, address) = bench.listen(ANY);
  let peer = Bench::tcp();
  let (peer_key, _stream) = peer.connect(address);
  let (key, mut stream) = bench.accept(listening, listener.as_ref());
  let op = bench.op();
  bench.selector.set_interest(key, Interest::Read, Some(op)).expect("the channel is open");
  peer.close(peer_key, CloseMode::Abort);
  assert_eq!(bench.log.next(), IoEvent::Ready { key, op, interest: Interest::Read });
  assert_eq!(read(&bench, key, stream.as_mut()), Err(ErrorKind::ConnectionReset));
  bench.is_quiet();
  bench.close(key, CloseMode::Graceful);
}

#[test]
fn ends_each_accept_once() {
  let bench = Bench::tcp();
  let (key, listener, address) = bench.listen(ANY);
  let op = bench.op();
  listener.accept(op, AcceptMode::Try).expect("the listener is open");
  assert_eq!(bench.log.next(), IoEvent::AcceptWouldBlock { key, op });

  let op = bench.op();
  listener.accept(op, AcceptMode::Wait).expect("the listener is open");
  listener.cancel_accept(bench.op());
  bench.is_quiet();
  listener.cancel_accept(op);
  assert_eq!(bench.log.next(), IoEvent::AcceptCancelled { key, op });

  let mut untaken = peer(address);
  let op = bench.op();
  listener.accept(op, AcceptMode::Wait).expect("the listener is open");
  let event = bench.log.next();
  let IoEvent::Accepted { accepted, .. } = event else { panic!("{event:?} is no connection") };
  let op = bench.op();
  listener.accept(op, AcceptMode::Wait).expect("the listener is open");
  bench.selector.cancel_and_close(key, CloseMode::Graceful);
  assert_eq!(bench.log.next(), IoEvent::AcceptCancelled { key, op });
  assert_eq!(bench.log.next(), IoEvent::Closed { key });
  assert!(bench.selector.take_accepted(accepted).is_none(), "it ended with its listener");
  assert_eq!(end_of(&mut untaken), Ok(0));
  let error = listener.accept(bench.op(), AcceptMode::Wait).expect_err("the listener is closed");
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Closed, IoPhase::Accept));
}

#[test]
fn binds_an_address_again_after_its_close() {
  let bench = Bench::tcp();
  let (key, listener, address) = bench.listen(ANY);
  let _peer = peer(address);
  let (connection, _stream) = bench.accept(key, listener.as_ref());

  let taken = bench.key();
  let request = ListenRequest { local: address, backlog: 1, options: SocketOptions::default() };
  let Err(error) = bench.selector.bind(taken, bench.op(), request) else { panic!("the address is in use") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::AddressInUse, IoPhase::Bind));
  let error = bench.selector.set_interest(taken, Interest::Read, None).expect_err("nothing is left of it");
  assert_eq!(error.kind(), IoErrorKind::Closed);

  // This side closes first, so the connection keeps the address for a while.
  bench.close(connection, CloseMode::Graceful);
  bench.close(key, CloseMode::Graceful);
  assert_eq!(bench.listen(address).2, address);
}

#[cfg(unix)]
#[test]
fn shares_an_address_between_listeners_that_ask_for_it() {
  let bench = Bench::tcp();
  let listen = |local| {
    let options = [InetSocketOption::ReusePort(true)].into_iter().collect();
    bench.selector.bind(bench.key(), bench.op(), ListenRequest { local, backlog: 1, options }).expect("a shared port");
    match bench.log.next() {
      | IoEvent::Bound { local, .. } => local,
      | other => panic!("{other:?} is not the end of the bind"),
    }
  };
  let first = listen(ANY);
  assert_eq!(listen(first), first);
}

#[test]
fn ends_a_refused_connect_with_a_failure() {
  let bench = Bench::tcp();
  // The host refuses a connect to the client of a connection, and nobody else gets its port. macOS does not
  // answer for a socket that is bound and neither listens nor is connected.
  let (listening, listener, address) = bench.listen(ANY);
  let client = peer(address);
  let (_, _server) = bench.accept(listening, listener.as_ref());
  let remote = client.local_addr().expect("it is connected");
  let (key, op, stream) = bench.start(remote);
  let _stream = stream.expect("the socket is registered before it connects");
  let event = bench.log.next();
  let IoEvent::ConnectFailed { key: failed, op: ended, error } = event else { panic!("{event:?} is no failure") };
  assert_eq!((failed, ended), (key, op));
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::ConnectionRefused, IoPhase::Connect));
  bench.close(key, CloseMode::Abort);
  bench.is_quiet();
}

#[test]
fn leaves_nothing_of_a_connect_whose_local_address_is_taken() {
  let bench = Bench::tcp();
  let (_, _listener, address) = bench.listen(ANY);
  let key = bench.key();
  let request = ConnectRequest { remote: address, local: Some(address), options: SocketOptions::default() };
  let Err(error) = bench.selector.connect(key, bench.op(), request) else { panic!("the address is in use") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::AddressInUse, IoPhase::Bind));
  let error = bench.selector.finish_connect(key, bench.op()).expect_err("nothing is left of it");
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Closed, IoPhase::Connect));
  bench.is_quiet();
}

/// Darwin configures no socket whose peer has gone, so an option of an adopted socket fails there.
#[cfg(target_vendor = "apple")]
#[test]
fn leaves_nothing_of_a_connection_whose_option_fails() {
  let bench = Bench::tcp();
  let (_, listener, address) = bench.listen(ANY);
  let gone = Bench::tcp();
  let (peer_key, _stream) = gone.connect(address);
  let op = bench.op();
  listener.accept(op, AcceptMode::Wait).expect("the listener is open");
  let event = bench.log.next();
  let IoEvent::Accepted { accepted, .. } = event else { panic!("{event:?} is no connection") };
  let stream = bench.selector.take_accepted(accepted).expect("nobody took it");
  gone.close(peer_key, CloseMode::Abort);
  // The reset is on its way over the loopback.
  sleep(dilated(Duration::from_millis(50)));
  let (key, options) = (bench.key(), [TcpSocketOption::KeepAlive(true)].into_iter().collect());
  let Err(error) = bench.selector.adopt(key, bench.op(), stream, options) else { panic!("the peer has gone") };
  assert_eq!(error.phase(), IoPhase::Configure);
  let error = bench.selector.set_interest(key, Interest::Read, None).expect_err("nothing is left of it");
  assert_eq!(error.kind(), IoErrorKind::Closed);
  bench.is_quiet();
}

#[test]
fn takes_only_its_own_accepted_sockets() {
  struct Foreign;
  impl AcceptedTcpStream for Foreign {
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send + Sync> {
      self
    }
  }
  let bench = Bench::tcp();
  let adopted = bench.selector.adopt(bench.key(), bench.op(), Box::new(Foreign), SocketOptions::default());
  let Err(error) = adopted else { panic!("a socket of another transport") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Unsupported, IoPhase::Register));
  bench.is_quiet();
}

#[test]
fn looks_again_only_at_a_connect_that_goes_on() {
  let bench = Bench::tcp();
  let (_, _listener, address) = bench.listen(ANY);
  let (key, _stream) = bench.connect(address);
  bench.selector.finish_connect(key, bench.op()).expect("the channel is open");
  let event = bench.log.next();
  assert!(matches!(&event, IoEvent::ConnectFailed { error, .. } if error.kind() == IoErrorKind::Other), "{event:?}");
}

#[test]
fn opens_no_files_yet() {
  let Err(error) = StdTcpTransport::new().open_file(&FilePath::new("any")) else { panic!("no file is opened") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Unsupported, IoPhase::Open));
}

/// Every way to end a selector closes its sockets, tells of each once and ends its thread.
#[test]
fn closes_everything_when_it_ends() {
  for is_dropped in [false, true] {
    let mut bench = Bench::tcp();
    let (listening, listener, address) = bench.listen(ANY);
    let mut peer = peer(address);
    let (connection, mut stream) = bench.accept(listening, listener.as_ref());
    let op = bench.op();
    listener.accept(op, AcceptMode::Wait).expect("the listener is open");
    bench.selector.set_interest(connection, Interest::Read, Some(bench.op())).expect("the channel is open");
    if is_dropped {
      bench.selector = Bench::tcp().selector;
    } else {
      bench.selector.shutdown();
      bench.selector.shutdown();
      let error = bench.selector.set_interest(connection, Interest::Read, None).expect_err("it has shut down");
      assert_eq!(error.kind(), IoErrorKind::Closed);
      let request = ListenRequest { local: ANY, backlog: 1, options: SocketOptions::default() };
      let refused = bench.selector.bind(bench.key(), bench.op(), request).err().map(|error| error.kind());
      assert_eq!(refused, Some(IoErrorKind::Closed));
    }
    let closed = |key| IoEvent::Closed { key };
    let expected = [IoEvent::AcceptCancelled { key: listening, op }, closed(listening), closed(connection)];
    assert_eq!(bench.last_events(), expected);
    assert_eq!(end_of(&mut peer), Ok(0));
    assert_eq!(stream.try_write(b"x").expect_err("the socket is gone").kind(), IoErrorKind::Closed);
    assert_eq!(Bench::tcp().listen(address).2, address, "the address is free");
  }
}

/// A selector that has ended is asked before a socket is opened. A socket would find that its address is taken.
#[test]
fn opens_nothing_for_a_request_that_it_refuses() {
  let bench = Bench::tcp();
  bench.selector.shutdown();
  bench.has_ended();
  let taken = TcpListener::bind(ANY).expect("a free port");
  let address = taken.local_addr().expect("a bound socket");

  let request = ConnectRequest { remote: address, local: Some(address), options: SocketOptions::default() };
  let Err(error) = bench.selector.connect(bench.key(), bench.op(), request) else { panic!("it has ended") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Closed, IoPhase::Connect), "no socket for a connect");

  let request = ListenRequest { local: address, backlog: 1, options: SocketOptions::default() };
  let Err(error) = bench.selector.bind(bench.key(), bench.op(), request) else { panic!("it has ended") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Closed, IoPhase::Bind), "no socket for a listener");
}

/// The receiver of the first end may take the address of the second listener already.
#[test]
fn closes_every_socket_before_it_tells_of_one() {
  for is_end in [false, true] {
    let keys = Arc::new(OnceLock::<[ChannelKey; 2]>::new());
    let taken = Arc::new(OnceLock::<SocketAddr>::new());
    let (tell, told) = channel();
    let (known, second) = (Arc::clone(&keys), Arc::clone(&taken));
    let bench = Bench::calling_back(move |selector, event| match (event, known.get()) {
      | (IoEvent::AcceptWouldBlock { .. }, _) if is_end => selector.shutdown(),
      // Both requests come from the thread of the selector, so its next round has them both.
      | (IoEvent::AcceptWouldBlock { .. }, Some(keys)) => {
        keys.iter().for_each(|key| selector.cancel_and_close(*key, CloseMode::Graceful));
      },
      | (IoEvent::Closed { key }, Some([first, _])) if key == first => {
        let address = *second.get().expect("the second listener has an address");
        let bound = TcpListener::bind(address).map(drop).map_err(|error| error.kind());
        tell.send(bound).expect("the test waits for it");
      },
      | _ => {},
    });
    let (first, listener, _) = bench.listen(ANY);
    let (second, _second, address) = bench.listen(ANY);
    taken.get_or_init(|| address);
    keys.get_or_init(|| [first, second]);
    listener.accept(bench.op(), AcceptMode::Try).expect("the listener is open");
    let found = told.recv_timeout(dilated(Duration::from_secs(10))).expect("the first listener ends");
    assert_eq!(found, Ok(()), "the address is free, at the end of the selector: {is_end}");
  }
}

/// The sink may call the selector on its own thread, also to end it, and a failure of the sink costs nothing.
#[test]
fn goes_on_while_the_sink_calls_back_and_fails() {
  let bench = Bench::calling_back(|selector, event| match event {
    | IoEvent::Bound { key, .. } if key.generation() == 0 => selector.cancel_and_close(*key, CloseMode::Graceful),
    | IoEvent::Closed { key } if key.generation() == 0 => panic_any("the sink fails"),
    | IoEvent::Bound { .. } => selector.shutdown(),
    | _ => {},
  });
  let (first, _, _) = bench.listen(ANY);
  assert_eq!((first.generation(), bench.log.next()), (0, IoEvent::Closed { key: first }));
  let (second, _, _) = bench.listen(ANY);
  assert_eq!(bench.log.next(), IoEvent::Closed { key: second });
  bench.has_ended();
}
