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

//! A peer without sockets: it takes the connections of the outbound streams and loses them on demand.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
};

use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_remote_port::tcp::{
  ConnectTarget, ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort, RemoteTcpConnectorPort,
  RemoteTcpObserver,
};

/// The magic and the stream in front of the frames, and the length in front of each frame.
const CONNECTION_HEADER: usize = 5;
const FRAME_HEADER: usize = 4;

#[derive(Default)]
struct Socket {
  written: Vec<u8>,
  events: VecDeque<ConnectionEvent>,
  is_closed: bool,
}

impl Socket {
  fn is_of(&self, stream: StreamId) -> bool {
    self.written.get(CONNECTION_HEADER - 1) == Some(&stream.to_byte())
  }

  /// The payloads of the frames that have come.
  fn frames(&self) -> Vec<Vec<u8>> {
    let (mut rest, mut frames) = (self.written.get(CONNECTION_HEADER..).unwrap_or_default(), Vec::new());
    while let Some((header, tail)) = rest.split_first_chunk::<FRAME_HEADER>() {
      let length = usize::try_from(u32::from_le_bytes(*header)).expect("a length");
      let Some((frame, next)) = tail.split_at_checked(length) else { break };
      frames.push(frame.to_vec());
      rest = next;
    }
    frames
  }
}

/// One connection, at both of its ends.
struct Line {
  socket: Mutex<Socket>,
  observer: Box<dyn RemoteTcpObserver>,
}

impl Line {
  fn with<R>(&self, change: impl FnOnce(&mut Socket) -> R) -> R {
    change(&mut self.socket.lock().expect("socket"))
  }

  fn tell(&self, event: ConnectionEvent) {
    self.with(|socket| socket.events.push_back(event));
    self.observer.events_ready();
  }
}

/// The end of a connection that a stream has.
struct StreamEnd(Arc<Line>);

impl RemoteTcpConnectionPort for StreamEnd {
  fn write(&mut self, bytes: Vec<u8>) {
    self.0.with(|socket| socket.written.extend(bytes));
    self.0.tell(ConnectionEvent::WriteAck);
  }

  fn resume_reading(&mut self) {}

  fn close(&mut self, command: ConnectionCloseCommand) {
    self.0.with(|socket| socket.is_closed = true);
    self.0.tell(match command {
      | ConnectionCloseCommand::Close => ConnectionEvent::Closed,
      | ConnectionCloseCommand::ConfirmedClose => ConnectionEvent::ConfirmedClosed,
      | ConnectionCloseCommand::Abort => ConnectionEvent::Aborted,
    });
  }

  fn poll_event(&mut self) -> Option<ConnectionEvent> {
    self.0.with(|socket| {
      let event = socket.events.pop_front();
      socket.is_closed |= matches!(event, Some(ConnectionEvent::ErrorClosed(_)));
      event
    })
  }
}

impl Drop for StreamEnd {
  fn drop(&mut self) {
    self.0.with(|socket| socket.is_closed = true);
  }
}

/// The connections of one association, in the order in which they were opened.
#[derive(Default)]
pub(crate) struct Wire(Mutex<Vec<Arc<Line>>>);

impl Wire {
  fn lines(&self) -> Vec<Arc<Line>> {
    self.0.lock().expect("wire").clone()
  }

  fn lines_of(&self, stream: StreamId) -> Vec<Arc<Line>> {
    self.lines().into_iter().filter(|line| line.with(|socket| socket.is_of(stream))).collect()
  }

  /// How many connections `stream` has opened.
  pub(crate) fn connections(&self, stream: StreamId) -> usize {
    self.lines_of(stream).len()
  }

  /// Whether a connection of `stream` is open.
  pub(crate) fn is_connected(&self, stream: StreamId) -> bool {
    self.lines_of(stream).iter().any(|line| line.with(|socket| !socket.is_closed))
  }

  /// How often the frame `payload` has come on the connections of `stream`.
  pub(crate) fn received(&self, stream: StreamId, payload: &[u8]) -> usize {
    let count = |line: &Arc<Line>| line.with(|socket| socket.frames().iter().filter(|frame| *frame == payload).count());
    self.lines_of(stream).iter().map(count).sum()
  }

  /// The peer resets the open connection of `stream`.
  pub(crate) fn lose(&self, stream: StreamId) {
    let open = self.lines_of(stream).into_iter().find(|line| line.with(|socket| !socket.is_closed));
    open.expect("an open connection").tell(ConnectionEvent::ErrorClosed("connection reset by peer".to_owned()));
  }
}

impl RemoteTcpConnectorPort for Wire {
  fn connect(&self, _: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    let line = Arc::new(Line { socket: Mutex::default(), observer });
    self.0.lock().expect("wire").push(Arc::clone(&line));
    line.observer.connected(Box::new(StreamEnd(Arc::clone(&line))));
  }
}
