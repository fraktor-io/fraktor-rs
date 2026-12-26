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

//! A `std::net` connection with a thread for its reads and one for its writes (`TcpConnection.scala`).

use std::{
  io::{Error, ErrorKind, Read, Result as IoResult, Write},
  net::{Shutdown, TcpStream},
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort, RemoteTcpObserver};
use socket2::SockRef;

use super::EventQueue;

/// The size of one read (`pekko.io.tcp.direct-buffer-size`).
const READ_SIZE: usize = 128 * 1024;

/// How long a write that the peer holds up goes on after an abort.
const ABORT_NOTICE: Duration = Duration::from_millis(50);

struct Shared {
  stream: TcpStream,
  events: EventQueue,
  /// This side has ended its output, so the end of the peer confirms the close.
  output_ended: AtomicBool,
  /// The peer has ended its output, so nothing more confirms the close.
  peer_ended: AtomicBool,
  /// The stream has reset the connection, so the write in flight gives up.
  aborted: AtomicBool,
}

impl Shared {
  /// Writes all of `bytes`, unless the connection is aborted.
  fn write(&self, mut bytes: &[u8]) -> IoResult<()> {
    while !bytes.is_empty() {
      match (&self.stream).write(bytes) {
        | Ok(0) => return Err(ErrorKind::WriteZero.into()),
        | Ok(count) => bytes = &bytes[count..],
        | Err(error) if error.kind() == ErrorKind::Interrupted => {},
        | Err(error) if is_timeout(&error) && !self.aborted.load(Ordering::SeqCst) => {},
        | Err(error) => return Err(error),
      }
    }
    Ok(())
  }

  /// Wakes a read that waits for the peer. The peer does not notice.
  fn stop_reading(&self) {
    drop(self.stream.shutdown(Shutdown::Read));
  }

  fn fail(&self, reason: String) {
    self.events.report(ConnectionEvent::ErrorClosed(reason));
  }
}

fn is_timeout(error: &Error) -> bool {
  matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

enum Command {
  Write(Vec<u8>),
  Close,
  ConfirmedClose,
}

/// The connection as its stream sees it. Its socket closes when both threads have ended.
pub(super) struct StdStreamConnection {
  shared: Arc<Shared>,
  commands: Option<Sender<Command>>,
  reads: Option<Sender<()>>,
  write_in_flight: bool,
}

/// The reads of a connection, each of them asked for.
pub(super) struct Reader {
  shared: Arc<Shared>,
  reads: Receiver<()>,
}

impl StdStreamConnection {
  /// Takes over `stream` and starts the thread of its writes. The caller runs the [`Reader`].
  pub(super) fn open(stream: TcpStream, observer: &Arc<dyn RemoteTcpObserver>) -> IoResult<(Self, Reader)> {
    stream.set_nodelay(true)?;
    if !cfg!(windows) {
      stream.set_write_timeout(Some(ABORT_NOTICE))?;
    }
    let events = EventQueue::new(Arc::clone(observer));
    let shared = Arc::new(Shared {
      stream,
      events,
      output_ended: AtomicBool::new(false),
      peer_ended: AtomicBool::new(false),
      aborted: AtomicBool::new(false),
    });
    let ((commands, written), (reads, asked)) = (channel(), channel());
    let writer = Arc::clone(&shared);
    thread::Builder::new().name("fraktor-remote-tcp-write".to_owned()).spawn(move || write_all(&writer, &written))?;
    let reader = Reader { shared: Arc::clone(&shared), reads: asked };
    Ok((Self { shared, commands: Some(commands), reads: Some(reads), write_in_flight: false }, reader))
  }

  fn send(&self, command: Command) {
    if let Some(commands) = &self.commands {
      // The writer has ended only after a last event.
      drop(commands.send(command));
    }
  }

  /// Resets the connection (`TcpConnection.scala:313-327`).
  fn abort(&mut self) {
    drop(SockRef::from(&self.shared.stream).set_linger(Some(Duration::ZERO)));
    self.shared.aborted.store(true, Ordering::SeqCst);
    // An end of the output here would reach the peer before the reset, and look like an ordinary close. Windows has
    // no other way out: a socket is of no use after a write that has timed out.
    let stopped = if cfg!(windows) && self.write_in_flight { Shutdown::Both } else { Shutdown::Read };
    drop(self.shared.stream.shutdown(stopped));
    (self.commands, self.reads) = (None, None);
  }
}

impl RemoteTcpConnectionPort for StdStreamConnection {
  fn write(&mut self, bytes: Vec<u8>) {
    self.write_in_flight = true;
    self.send(Command::Write(bytes));
  }

  fn resume_reading(&mut self) {
    // The reader has ended when there is nothing left to read.
    if self.reads.as_ref().is_some_and(|reads| reads.send(()).is_err()) {
      self.reads = None;
    }
  }

  fn close(&mut self, command: ConnectionCloseCommand) {
    match command {
      | ConnectionCloseCommand::Close => self.send(Command::Close),
      | ConnectionCloseCommand::ConfirmedClose => self.send(Command::ConfirmedClose),
      | ConnectionCloseCommand::Abort => {
        self.shared.events.report(ConnectionEvent::Aborted);
        self.abort();
      },
    }
  }

  fn poll_event(&mut self) -> Option<ConnectionEvent> {
    let event = self.shared.events.poll();
    if event == Some(ConnectionEvent::WriteAck) {
      self.write_in_flight = false;
    }
    event
  }
}

impl Drop for StdStreamConnection {
  fn drop(&mut self) {
    if !self.shared.events.has_ended() {
      self.abort();
    }
  }
}

fn write_all(shared: &Shared, commands: &Receiver<Command>) {
  for command in commands {
    match command {
      | Command::Write(bytes) => match shared.write(&bytes) {
        | Ok(()) => shared.events.report(ConnectionEvent::WriteAck),
        | Err(error) => {
          shared.fail(error.to_string());
          return shared.stop_reading();
        },
      },
      | Command::Close => {
        shared.events.report(ConnectionEvent::Closed);
        drop(shared.stream.shutdown(Shutdown::Both));
        return;
      },
      | Command::ConfirmedClose => {
        shared.output_ended.store(true, Ordering::SeqCst);
        // Each side sets its own flag first, so one of the two threads sees both.
        if shared.stream.shutdown(Shutdown::Write).is_err() || shared.peer_ended.load(Ordering::SeqCst) {
          // The peer has closed first (`TcpConnection.scala:275-280`).
          shared.events.report(ConnectionEvent::ConfirmedClosed);
          return shared.stop_reading();
        }
      },
    }
  }
}

impl Reader {
  /// Reads once for each time it is asked, until the end of the input.
  pub(super) fn run(self) {
    let mut buffer = vec![0_u8; READ_SIZE];
    while self.reads.recv().is_ok() {
      let outcome = read(&self.shared.stream, &mut buffer);
      self.shared.peer_ended.store(matches!(outcome, Ok(0)), Ordering::SeqCst);
      let event = match outcome {
        | Ok(0) if self.shared.output_ended.load(Ordering::SeqCst) => ConnectionEvent::ConfirmedClosed,
        | Ok(0) => ConnectionEvent::PeerClosed,
        | Ok(count) => ConnectionEvent::Received(buffer[..count].to_vec()),
        | Err(error) => ConnectionEvent::ErrorClosed(error.to_string()),
      };
      let ended = !matches!(event, ConnectionEvent::Received(_));
      self.shared.events.report(event);
      if ended {
        return;
      }
    }
  }
}

fn read(mut stream: &TcpStream, buffer: &mut [u8]) -> IoResult<usize> {
  loop {
    match stream.read(buffer) {
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      | outcome => return outcome,
    }
  }
}
