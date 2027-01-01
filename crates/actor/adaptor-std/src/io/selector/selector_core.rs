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

//! What a selector, its channels and its thread share.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use std::sync::{Mutex, MutexGuard, PoisonError};

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey};
use fraktor_actor_port::io::requests::CloseMode;
use socket2::Socket;

use super::command::Command;
use super::{Registration, Reservation};
use crate::io::sys::{closed_error, wake_up};
use crate::io::tcp::StdAcceptedStream;

#[cfg(all(test, unix))]
#[path = "selector_core_test.rs"]
mod tests;

struct Inbox {
  commands: Vec<Command>,
  /// The places that are reserved or registered, and that nobody has asked to close.
  open: BTreeSet<ChannelKey>,
  /// The connections that nobody has taken.
  accepted: BTreeMap<AcceptedId, StdAcceptedStream>,
  waker: Option<Socket>,
  /// The thread has been woken and has not looked at the commands since.
  is_woken: bool,
  is_closing: bool,
}

impl Inbox {
  fn push(&mut self, command: Command) {
    self.commands.push(command);
    self.wake_thread();
  }

  /// A wake that fails is tried again by the next command.
  fn wake_thread(&mut self) {
    if let Some(waker) = self.waker.as_ref().filter(|_| !self.is_woken) {
      self.is_woken = wake_up(waker);
    }
  }
}

/// What a selector, its channels and its thread share.
///
/// The thread runs every command, as the tasks of `ChannelRegistryImpl` run on the selector thread, and a
/// second command does not wake it again (`SelectionHandler.scala:293-297`).
pub struct SelectorCore {
  inbox: Mutex<Inbox>,
}

impl SelectorCore {
  /// A core whose thread is woken by `waker`.
  pub const fn new(waker: Socket) -> Self {
    let inbox = Inbox {
      commands: Vec::new(),
      open: BTreeSet::new(),
      accepted: BTreeMap::new(),
      waker: Some(waker),
      is_woken: false,
      is_closing: false,
    };
    Self { inbox: Mutex::new(inbox) }
  }

  fn inbox(&self) -> MutexGuard<'_, Inbox> {
    self.inbox.lock().unwrap_or_else(PoisonError::into_inner)
  }

  /// Whether the selector takes requests. Its thread may still run when it no longer does.
  pub fn is_running(&self) -> bool {
    !self.inbox().is_closing
  }

  /// Asks for the place of a socket, before one is opened. A selector that has ended refuses.
  pub fn reserve(&self, key: ChannelKey, phase: IoPhase) -> Result<Reservation<'_>, IoError> {
    let mut inbox = self.inbox();
    if inbox.is_closing {
      return Err(closed_error(phase));
    }
    if !inbox.open.insert(key) {
      return Err(IoError::new(IoErrorKind::Other, phase).with_description("the key of the channel is in use"));
    }
    drop(inbox);
    Ok(Reservation::new(self, key, phase))
  }

  /// Hands the socket of a reserved place to the thread. An end in between has taken the place back.
  pub(super) fn register(&self, key: ChannelKey, phase: IoPhase, registration: Registration) -> Result<(), IoError> {
    self.request(key, phase, Command::Register(key, Box::new(registration)))
  }

  /// Gives a reserved place back.
  pub(super) fn release(&self, key: ChannelKey) {
    self.inbox().open.remove(&key);
  }

  /// Asks the thread for something about an open socket.
  pub fn request(&self, key: ChannelKey, phase: IoPhase, command: Command) -> Result<(), IoError> {
    let mut inbox = self.inbox();
    if !inbox.open.contains(&key) {
      return Err(closed_error(phase));
    }
    inbox.push(command);
    Ok(())
  }

  /// Asks the thread to close a socket, once.
  pub fn close(&self, key: ChannelKey, mode: CloseMode) {
    let mut inbox = self.inbox();
    if inbox.open.remove(&key) {
      inbox.push(Command::Close(key, mode));
    }
  }

  /// Asks the thread to close every socket and to end. Nothing is asked after this, so the waker goes too.
  /// The end of a pair wakes the thread of a Unix host when the wake itself fails.
  pub fn shut_down(&self) {
    let mut inbox = self.inbox();
    inbox.is_closing = true;
    inbox.open.clear();
    inbox.wake_thread();
    let waker = inbox.waker.take();
    drop(inbox);
    drop(waker);
  }

  /// Takes the commands, and whether the thread has to end after them.
  pub fn take_commands(&self) -> (Vec<Command>, bool) {
    let mut inbox = self.inbox();
    inbox.is_woken = false;
    (take(&mut inbox.commands), inbox.is_closing)
  }

  /// Keeps an accepted connection.
  pub fn keep(&self, id: AcceptedId, stream: StdAcceptedStream) {
    self.inbox().accepted.insert(id, stream);
  }

  /// Hands out an accepted connection, once.
  pub fn take_accepted(&self, id: AcceptedId) -> Option<StdAcceptedStream> {
    self.inbox().accepted.remove(&id)
  }

  /// Closes the connections of `listener` that nobody took.
  pub fn drop_accepted(&self, listener: ChannelKey) {
    let mut left = Vec::new();
    let mut inbox = self.inbox();
    while let Some((&id, _)) = inbox.accepted.range(AcceptedId::new(listener, 0)..).next() {
      if id.listener() != listener {
        break;
      }
      left.extend(inbox.accepted.remove(&id));
    }
    drop(inbox);
    drop(left);
  }

  /// Refuses every further request and releases the waker. Returns the commands that nobody ran.
  pub fn end(&self) -> Vec<Command> {
    let mut inbox = self.inbox();
    inbox.is_closing = true;
    inbox.open.clear();
    let waker = inbox.waker.take();
    let commands = take(&mut inbox.commands);
    drop(inbox);
    drop(waker);
    commands
  }
}
