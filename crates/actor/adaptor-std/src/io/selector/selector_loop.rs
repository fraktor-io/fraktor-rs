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

//! The thread of a selector.

use std::collections::BTreeMap;
use std::io::Error;
use std::mem::take;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId};
use fraktor_actor_port::io::requests::{AcceptMode, CloseMode, Interest};
use fraktor_actor_port::io::{IoEvent, IoEventSink};
use socket2::Socket;

use super::command::Command;
use super::{Connecting, Registration, SelectorCore};
use crate::io::sys::{
  io_error, is_connected, local_address, retried, start_connecting, take_wakes, PollSet, Readiness,
};
use crate::io::tcp::{self, StdAcceptedStream};

#[cfg(all(test, unix))]
#[path = "selector_loop_test.rs"]
mod tests;

/// The longest wait, so that a wake that was lost costs no more. The `MaxSelectMillis` of
/// `SelectionHandler.scala:85-90`.
const MAX_WAIT: Duration = Duration::from_secs(10);

/// How long the thread rests when the operating system has no memory for a wait.
const REST: Duration = Duration::from_millis(10);

/// The thread of a selector. It alone waits for the sockets, closes them and posts events.
///
/// A drop closes what is left, so that a failure of the thread leaks nothing either.
pub struct SelectorLoop {
  core: Arc<SelectorCore>,
  wakes: Socket,
  registrations: BTreeMap<ChannelKey, Registration>,
  /// What the closed sockets have still to be told of.
  ended: Vec<IoEvent>,
  /// The last field, so that no socket is left when the receiver learns that the selector let go of it.
  sink: Box<dyn IoEventSink>,
}

impl SelectorLoop {
  /// A loop that `wakes` interrupts.
  pub fn new(core: Arc<SelectorCore>, sink: Box<dyn IoEventSink>, wakes: Socket) -> Self {
    Self { core, wakes, registrations: BTreeMap::new(), ended: Vec::new(), sink }
  }

  /// Runs until the selector shuts down.
  pub fn run(mut self) {
    let (mut set, mut waited) = (PollSet::default(), Vec::new());
    loop {
      let (commands, is_closing) = self.core.take_commands();
      for command in commands {
        guarded(|| self.execute(command));
      }
      if is_closing {
        return;
      }
      self.tell_of_ends();
      guarded(|| self.wait(&mut set, &mut waited));
    }
  }

  /// Waits for one round, and tells of the sockets that are ready. A request that is told of ends, so
  /// nothing is told twice.
  fn wait(&mut self, set: &mut PollSet, waited: &mut Vec<ChannelKey>) {
    set.clear();
    waited.clear();
    set.push(&self.wakes, Readiness { read: true, write: false });
    for (key, registration) in &self.registrations {
      let waits = registration.waits();
      let added = waits.is_any().then(|| {
        let socket = registration.socket.lock();
        socket.as_ref().map(|socket| set.push(socket, waits))
      });
      if added.flatten().is_some() {
        waited.push(*key);
      }
    }
    if set.wait(MAX_WAIT).is_err() {
      thread::sleep(REST);
      return;
    }
    let mut found = set.found();
    if found.next().is_some_and(Readiness::is_any) {
      take_wakes(&self.wakes);
    }
    for (key, ready) in waited.iter().zip(found) {
      self.tell(*key, ready);
    }
    if cfg!(windows) {
      self.look_at_connects();
    }
  }

  /// Tells of the connects that have ended although the wait did not say so. `WSAPoll` hides a connect that
  /// failed before Windows 10 version 2004. A connect that goes on is not told of, because the receiver asks
  /// only a few times.
  fn look_at_connects(&mut self) {
    let look = |(key, registration): (&ChannelKey, &mut Registration)| end_of_connect(*key, registration);
    let ended: Vec<_> = self.registrations.iter_mut().filter_map(look).collect();
    for event in ended {
      self.post(event);
    }
  }

  fn tell(&mut self, key: ChannelKey, ready: Readiness) {
    let Some(registration) = self.registrations.get_mut(&key).filter(|_| ready.is_any()) else {
      return;
    };
    if registration.connecting.is_some() {
      return self.finish_connect(key);
    }
    if let Some(op) = registration.accept.take_if(|_| ready.read) {
      return self.accept(key, op, AcceptMode::Wait);
    }
    // Pekko tells of a write before a read (`SelectionHandler.scala:172-177`).
    let write = registration.write.take_if(|_| ready.write);
    let read = registration.read.take_if(|_| ready.read);
    if let Some(op) = write {
      self.post(IoEvent::Ready { key, op, interest: Interest::Write });
    }
    if let Some(op) = read {
      self.post(IoEvent::Ready { key, op, interest: Interest::Read });
    }
  }

  fn execute(&mut self, command: Command) {
    match command {
      | Command::Register(key, mut registration) => {
        let started = registration.started.take();
        self.registrations.insert(key, *registration);
        match started {
          | Some(event) => self.post(event),
          | None => self.start_connect(key),
        }
      },
      | Command::FinishConnect(key, op) => {
        if let Some(connecting) = self.registrations.get_mut(&key).and_then(|found| found.connecting.as_mut()) {
          connecting.op = Some(op);
          self.finish_connect(key);
        } else {
          self.post(IoEvent::ConnectFailed { key, op, error: not_connecting() });
        }
      },
      | Command::SetInterest(key, interest, op) => {
        if let Some(registration) = self.registrations.get_mut(&key) {
          match interest {
            | Interest::Read => registration.read = op,
            | Interest::Write => registration.write = op,
          }
        }
      },
      | Command::Accept(key, op, mode) => {
        self.cancel_accept(key, |_| true);
        self.accept(key, op, mode);
      },
      | Command::CancelAccept(key, op) => self.cancel_accept(key, |waiting| waiting == op),
      | Command::Close(key, mode) => self.close(key, mode),
    }
  }

  /// Connects a socket that was registered for it. The next wait tells how that goes on.
  fn start_connect(&mut self, key: ChannelKey) {
    let Some(registration) = self.registrations.get_mut(&key) else {
      return;
    };
    let Some(Connecting { op: Some(op), remote, .. }) = registration.connecting else {
      return;
    };
    let started =
      retried(registration.socket.lock().as_ref(), IoPhase::Connect, |socket| start_connecting(socket, remote));
    if let Err(error) = started {
      registration.connecting = None;
      self.post(IoEvent::ConnectFailed { key, op, error });
    }
  }

  /// Tells how the connect of a socket goes on, or that it still does.
  fn finish_connect(&mut self, key: ChannelKey) {
    let Some(registration) = self.registrations.get_mut(&key) else {
      return;
    };
    let event = end_of_connect(key, registration).or_else(|| {
      let op = registration.connecting.as_mut()?.op.take()?;
      Some(IoEvent::ConnectPending { key, op })
    });
    if let Some(event) = event {
      self.post(event);
    }
  }

  fn accept(&mut self, key: ChannelKey, op: OperationId, mode: AcceptMode) {
    let Some(registration) = self.registrations.get_mut(&key) else {
      return;
    };
    let stream = retried(registration.socket.lock().as_ref(), IoPhase::Accept, StdAcceptedStream::accept);
    let event = match stream {
      | Ok(stream) => {
        let accepted = AcceptedId::new(key, registration.accepted);
        registration.accepted += 1;
        self.core.keep(accepted, stream);
        IoEvent::Accepted { key, op, accepted }
      },
      | Err(error) if error.kind() == IoErrorKind::WouldBlock => match mode {
        | AcceptMode::Wait => {
          registration.accept = Some(op);
          return;
        },
        | AcceptMode::Try => IoEvent::AcceptWouldBlock { key, op },
      },
      | Err(error) => IoEvent::AcceptFailed { key, op, error },
    };
    self.post(event);
  }

  fn cancel_accept(&mut self, key: ChannelKey, is_meant: impl FnOnce(OperationId) -> bool) {
    let waiting = self.registrations.get_mut(&key).and_then(|found| found.accept.take_if(|op| is_meant(*op)));
    if let Some(op) = waiting {
      self.post(IoEvent::AcceptCancelled { key, op });
    }
  }

  /// Closes a socket. The receiver hears of it later, because it may run for long and other sockets wait to
  /// be closed. Pekko gives a task of its own to each of the two (`SelectionHandler.scala:255-280`).
  fn close(&mut self, key: ChannelKey, mode: CloseMode) {
    if let Some(registration) = self.registrations.remove(&key) {
      registration.socket.close(mode);
      self.core.drop_accepted(key);
      self.ended.extend(registration.accept.map(|op| IoEvent::AcceptCancelled { key, op }));
      self.ended.push(IoEvent::Closed { key });
    }
  }

  /// Tells of the sockets that are closed.
  fn tell_of_ends(&mut self) {
    for event in take(&mut self.ended) {
      self.post(event);
    }
  }

  fn post(&self, event: IoEvent) {
    guarded(|| self.sink.post(event));
  }
}

impl Drop for SelectorLoop {
  fn drop(&mut self) {
    for command in self.core.end() {
      if let Command::Register(key, registration) = command {
        self.registrations.insert(key, *registration);
      }
    }
    while let Some((&key, _)) = self.registrations.first_key_value() {
      self.close(key, CloseMode::Graceful);
    }
    self.tell_of_ends();
  }
}

/// Goes on when `task` or a receiver fails, as Pekko does (`SelectionHandler.scala:194-198,300-309`). The hook
/// for panics has reported the failure then.
fn guarded(task: impl FnOnce()) {
  drop(catch_unwind(AssertUnwindSafe(task)));
}

/// How the connect of a socket has ended, or `None` while it goes on.
fn end_of_connect(key: ChannelKey, registration: &mut Registration) -> Option<IoEvent> {
  let op = registration.connecting.as_ref()?.op?;
  let connected = retried(registration.socket.lock().as_ref(), IoPhase::Connect, is_connected);
  if matches!(connected, Ok(false)) {
    return None;
  }
  let Connecting { remote, options, .. } = registration.connecting.take()?;
  let ready = connected.and_then(|_| {
    retried(registration.socket.lock().as_ref(), IoPhase::Configure, |socket| {
      tcp::complete_connect(socket, &options)?;
      local_address(socket)
    })
  });
  Some(match ready {
    | Ok(local) => IoEvent::Connected { key, op, remote, local },
    | Err(error) => IoEvent::ConnectFailed { key, op, error },
  })
}

fn not_connecting() -> IoError {
  io_error(&Error::other("the socket is not connecting"), IoPhase::Connect)
}
