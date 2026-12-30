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

//! The task that owns the socket of a connection (`TcpConnection.scala`).

use std::{
  future::poll_fn,
  io::{ErrorKind, Result as IoResult},
  sync::mpsc,
  task::Poll,
};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpObserver};
use tokio::{
  io::AsyncWriteExt,
  sync::mpsc::{unbounded_channel, UnboundedReceiver},
};

use super::{Command, OpenSocket, PendingObserver, TokioStreamConnection};

/// The size of one read (`pekko.io.tcp.direct-buffer-size`).
const READ_SIZE: usize = 128 * 1024;

enum Wake {
  /// A command, or `None` when the stream has dropped its end.
  Command(Option<Command>),
  Writable,
  Readable,
}

pub(super) struct ConnectionTask {
  /// Finished once the last event is reported, or nobody listens any more.
  socket: OpenSocket,
  commands: UnboundedReceiver<Command>,
  events: mpsc::Sender<ConnectionEvent>,
  observer: Box<dyn RemoteTcpObserver>,
  /// The write in flight, and how much of it is written.
  outbound: Option<(Vec<u8>, usize)>,
  read_requested: bool,
  closing: Option<ConnectionCloseCommand>,
  output_ended: bool,
  peer_ended: bool,
}

impl ConnectionTask {
  /// Hands the connection over `socket` to `observer`, and serves it until it ends.
  pub(super) async fn run(mut socket: OpenSocket, observer: PendingObserver) {
    if let Err(error) = socket.stream().set_nodelay(true) {
      socket.reset();
      return observer.failed(error.to_string());
    }
    let ((requests, commands), (events, reported)) = (unbounded_channel(), mpsc::channel());
    let connection = Box::new(TokioStreamConnection::new(requests, reported));
    let Some(observer) = observer.connected(connection) else { return };
    let task = Self {
      socket,
      commands,
      events,
      observer,
      outbound: None,
      read_requested: false,
      closing: None,
      output_ended: false,
      peer_ended: false,
    };
    task.serve().await;
  }

  async fn serve(mut self) {
    let mut buffer = vec![0_u8; READ_SIZE];
    loop {
      let last = match self.next().await {
        | Wake::Command(None) => return self.socket.reset(),
        | Wake::Command(Some(command)) => self.accept(command),
        | Wake::Writable => self.write(),
        | Wake::Readable => self.read(&mut buffer),
      };
      let last = match last {
        | None => self.close_when_written().await,
        | last => last,
      };
      if let Some(last) = last {
        self.socket.finish();
        return self.report(last);
      }
    }
  }

  async fn next(&mut self) -> Wake {
    poll_fn(|cx| {
      if let Poll::Ready(command) = self.commands.poll_recv(cx) {
        return Poll::Ready(Wake::Command(command));
      }
      if self.outbound.is_some() && self.socket.stream().poll_write_ready(cx).is_ready() {
        return Poll::Ready(Wake::Writable);
      }
      if self.read_requested && self.socket.stream().poll_read_ready(cx).is_ready() {
        return Poll::Ready(Wake::Readable);
      }
      Poll::Pending
    })
    .await
  }

  fn accept(&mut self, command: Command) -> Option<ConnectionEvent> {
    match command {
      // Empty writes are acknowledged by the connection task even when the socket is
      // backpressured (TcpConnection.scala:441-451).
      | Command::Write(bytes) if bytes.is_empty() => self.report(ConnectionEvent::WriteAck),
      | Command::Write(bytes) => self.outbound = Some((bytes, 0)),
      | Command::ResumeReading => self.read_requested = !self.peer_ended,
      | Command::Close(ConnectionCloseCommand::Abort) => {
        self.socket.reset();
        return Some(ConnectionEvent::Aborted);
      },
      | Command::Close(command) => self.closing = Some(command),
    }
    None
  }

  fn write(&mut self) -> Option<ConnectionEvent> {
    let (bytes, written) = self.outbound.as_mut()?;
    match retry(self.socket.stream().try_write(&bytes[*written..])) {
      | Ok(count) => *written += count.unwrap_or_default(),
      | Err(reason) => return Some(ConnectionEvent::ErrorClosed(reason)),
    }
    if *written == bytes.len() {
      self.outbound = None;
      self.report(ConnectionEvent::WriteAck);
    }
    None
  }

  fn read(&mut self, buffer: &mut [u8]) -> Option<ConnectionEvent> {
    let count = match retry(self.socket.stream().try_read(buffer)) {
      | Ok(None) => return None,
      | Ok(Some(count)) => count,
      | Err(reason) => return Some(ConnectionEvent::ErrorClosed(reason)),
    };
    self.read_requested = false;
    if count > 0 {
      self.report(ConnectionEvent::Received(buffer[..count].to_vec()));
      return None;
    }
    self.peer_ended = true;
    if self.output_ended {
      return Some(ConnectionEvent::ConfirmedClosed);
    }
    self.report(ConnectionEvent::PeerClosed);
    None
  }

  /// Carries out a close once the write in flight is done (`TcpConnection.scala:256-285`).
  async fn close_when_written(&mut self) -> Option<ConnectionEvent> {
    if self.outbound.is_some() {
      return None;
    }
    match self.closing.take()? {
      | ConnectionCloseCommand::ConfirmedClose => {
        self.output_ended = true;
        let is_shut_down = self.socket.stream().shutdown().await.is_ok();
        (self.peer_ended || !is_shut_down).then_some(ConnectionEvent::ConfirmedClosed)
      },
      | ConnectionCloseCommand::Close | ConnectionCloseCommand::Abort => Some(ConnectionEvent::Closed),
    }
  }

  fn report(&self, event: ConnectionEvent) {
    if self.events.send(event).is_ok() {
      self.observer.events_ready();
    }
  }
}

impl Drop for ConnectionTask {
  /// The runtime drops a task that it stops. The peer must not take that for an ordinary end
  /// (`TcpConnection.scala:404-418`), and the stream must not wait for the task.
  fn drop(&mut self) {
    if !self.socket.is_finished() {
      self.socket.reset();
      self.report(ConnectionEvent::ErrorClosed("the Tokio runtime has stopped".to_owned()));
    }
  }
}

/// `None` when the socket was not ready after all.
fn retry(outcome: IoResult<usize>) -> Result<Option<usize>, String> {
  match outcome {
    | Ok(count) => Ok(Some(count)),
    | Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => Ok(None),
    | Err(error) => Err(error.to_string()),
  }
}
