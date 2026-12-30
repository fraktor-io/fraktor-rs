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

//! What the actors of incoming and outgoing connections have in common.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::net::SocketAddr;

use fraktor_actor_domain::io::tcp::{
  ConnectionEnd, ConnectionPhase, EndVerdict, ReadGate, ReadStep, ResumeVerdict, WriteProgress, WriteProgressError,
  WriteState, WriteVerdict,
};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::requests::{CloseMode, Interest};
use fraktor_actor_port::io::TcpStreamChannel;

use super::original_command::OriginalCommand;
use super::pending_write::PendingWrite;
use super::shared::Shared;
use super::unregistered::Unregistered;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting},
    supervision::ActorError,
    ActorContext,
  },
  bytes::byte_string::ByteString,
  io::{
    selection_handler::{ChannelReadable, ChannelRegistration, ChannelWritable},
    tcp::protocol::{CloseCommand, ConnectionClosed, Register, TcpCommand, TcpEvent, WriteCommand},
    tcp::TcpSettings,
  },
  message::Message,
  sync::Arc,
};

/// The registration of a connection, and what it reads from and writes to.
pub(super) type Socket = (ChannelRegistration, Box<dyn TcpStreamChannel>);

/// Who hears of the end once the socket is closed. Mirrors `CloseInformation`.
struct Ending {
  parties: Vec<ActorRef>,
  event: Message,
}

/// What the actors of incoming and outgoing connections have in common. Mirrors `TcpConnection`.
///
/// [`ConnectionPhase`], [`WriteState`] and [`ReadGate`] decide, and this has the bytes, the socket and the
/// addresses of the parties.
pub(super) struct TcpConnection {
  shared: Arc<Shared>,
  commander: ActorRef,
  phase: ConnectionPhase,
  writing: WriteState,
  reading: ReadGate,
  socket: Option<Socket>,
  /// Mirrors `info.handler`. Until somebody registers, the commander takes this part.
  handler: ActorRef,
  uses_resume_writing: bool,
  pending: Option<PendingWrite>,
  /// Who waits to write again.
  waiter: Option<ActorRef>,
  /// Who asked for the end that waits for the pending write.
  closer: Option<ActorRef>,
  watched: Option<ActorRef>,
  ending: Option<Ending>,
}

impl TcpConnection {
  pub(super) fn new(shared: Arc<Shared>, commander: ActorRef, pull_mode: bool) -> Self {
    Self {
      shared,
      handler: commander.clone(),
      commander,
      phase: ConnectionPhase::Connecting,
      writing: WriteState::NEW,
      reading: ReadGate::new(pull_mode),
      socket: None,
      uses_resume_writing: false,
      pending: None,
      waiter: None,
      closer: None,
      watched: None,
      ending: None,
    }
  }

  pub(super) const fn phase(&self) -> ConnectionPhase {
    self.phase
  }

  pub(super) fn attach(&mut self, socket: Socket) {
    self.socket = Some(socket);
  }

  pub(super) fn watch_commander(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let commander = self.commander.clone();
    self.sign_death_pact(context, commander)
  }

  /// The connection ends with `actor`, and with nobody else.
  fn sign_death_pact(&mut self, context: &mut ActorContext<'_>, actor: ActorRef) -> Result<(), ActorError> {
    self.unsign_death_pact(context);
    context.watch(&actor).map_err(ActorError::from)?;
    self.watched = Some(actor);
    Ok(())
  }

  fn unsign_death_pact(&mut self, context: &mut ActorContext<'_>) {
    if let Some(actor) = self.watched.take() {
      context.unwatch(&actor);
    }
  }

  pub(super) fn finish_connect(&self) -> Result<(), IoError> {
    match &self.socket {
      | Some((registration, _)) => registration.finish_connect(),
      | None => Err(IoError::new(IoErrorKind::Closed, IoPhase::Connect)),
    }
  }

  /// Mirrors `completeConnect`. The host has applied the options.
  pub(super) fn established(&mut self, context: &mut ActorContext<'_>, remote: SocketAddr, local: SocketAddr) {
    if self.phase.establish() {
      context.tell(&self.commander, TcpEvent::Connected { remote, local });
      let timeout = self.shared.settings.register_timeout;
      context.set_receive_timeout(timeout.map_or(ReceiveTimeoutSetting::Undefined, ReceiveTimeoutSetting::Finite));
    }
  }

  /// Ends an attempt that failed. The commander gets `answer`.
  pub(super) fn refused(&mut self, context: &mut ActorContext<'_>, answer: Message) {
    self.stop_with(context, vec![self.commander.clone()], answer, CloseMode::Abort);
  }

  /// Takes a message after the connect.
  pub(super) fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match self.phase {
      | ConnectionPhase::AwaitingRegister => self.receive_unregistered(context, message),
      | ConnectionPhase::Open | ConnectionPhase::Draining(_) => self.receive_registered(context, message),
      | ConnectionPhase::Closing => {
        if message.is::<Unregistered>() {
          let this = context.self_ref();
          context.stop(&this);
        }
        // Everything else comes too late, as after a reset by the peer.
        Ok(())
      },
      | ConnectionPhase::Connecting => {
        context.unhandled(message);
        Ok(())
      },
    }
  }

  /// Mirrors `waitingForRegistration`.
  fn receive_unregistered(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<TcpCommand>() {
      | Some(TcpCommand::Register(register)) => return self.register(context, register),
      | Some(TcpCommand::ResumeReading) => {
        self.reading.resume();
        return Ok(());
      },
      | Some(TcpCommand::SuspendReading) => {
        self.reading.suspend();
        return Ok(());
      },
      | _ => {},
    }
    if let Some(command) = message.downcast_ref::<CloseCommand>() {
      self.close(context, *command, &message);
    } else if message.is::<ReceiveTimeout>() {
      let timeout = self.shared.settings.register_timeout;
      context.log_debug(&format!("Configured registration timeout of [{timeout:?}] expired, stopping"));
      let this = context.self_ref();
      context.stop(&this);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }

  fn register(&mut self, context: &mut ActorContext<'_>, register: &Register) -> Result<(), ActorError> {
    if self.phase.register() {
      if *register.handler() != self.commander {
        self.sign_death_pact(context, register.handler().clone())?;
      }
      self.handler = register.handler().clone();
      self.uses_resume_writing = register.uses_resume_writing();
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      if self.reading.register() {
        return self.read(context);
      }
    }
    Ok(())
  }

  /// Mirrors `connected` and `closingWithPendingWrite`.
  fn receive_registered(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ChannelReadable>() {
      return self.read(context);
    }
    if message.is::<ChannelWritable>() {
      return self.writable(context);
    }
    if let Some(command) = message.downcast_ref::<CloseCommand>() {
      self.close(context, *command, &message);
      return Ok(());
    }
    match message.downcast_ref::<TcpCommand>() {
      | Some(TcpCommand::ResumeReading) => {
        self.reading.resume();
        return self.read(context);
      },
      | Some(TcpCommand::SuspendReading) => {
        self.suspend_reading(context);
        return Ok(());
      },
      | _ => {},
    }
    if self.phase.takes_writes() {
      match message.downcast_ref::<TcpCommand>() {
        | Some(TcpCommand::Write(write)) => return self.write(context, write, &message),
        | Some(TcpCommand::ResumeWriting) => {
          self.resume_writing(context, &message);
          return Ok(());
        },
        | _ => {},
      }
    }
    context.unhandled(message);
    Ok(())
  }

  /// Mirrors `suspendReading`.
  fn suspend_reading(&mut self, context: &mut ActorContext<'_>) {
    self.reading.suspend();
    if let Some((registration, _)) = &mut self.socket {
      if let Err(error) = registration.disable_interest(Interest::Read) {
        self.broken(context, error);
      }
    }
  }

  /// Mirrors `doRead`.
  fn read(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if !self.reading.is_open() {
      return Ok(());
    }
    let Some((registration, stream)) = &mut self.socket else {
      return Ok(());
    };
    let settings = &self.shared.settings;
    let mut buffer = self.shared.buffers.acquire().map_err(ActorError::from)?;
    let mut budget = self.reading.budget(settings.direct_buffer_size, settings.max_received_message_size);
    let failure = loop {
      let Some(space) = budget.space() else {
        self.read_later(context);
        return Ok(());
      };
      let part = &mut buffer[..usize::try_from(space).map_err(ActorError::from)?];
      let read = match read_part(&mut **stream, part) {
        | Ok(Some(read)) => read,
        | Ok(None) => {
          drop(buffer);
          let closer = self.closer.take();
          self.end(context, ConnectionEnd::Peer, closer);
          return Ok(());
        },
        | Err(error) => break error,
      };
      trace(context, settings, || format!("Read [{read}] bytes."));
      if read > 0 {
        context.tell(&self.handler, TcpEvent::Received(ByteString::from_array(&buffer, 0, read)));
      }
      match budget.read(u32::try_from(read).map_err(ActorError::from)?) {
        | ReadStep::Again => {},
        | ReadStep::Stop => return Ok(()),
        | ReadStep::Wait => match registration.enable_interest(Interest::Read) {
          | Ok(()) => return Ok(()),
          | Err(error) => break error,
        },
      }
    };
    drop(buffer);
    self.broken(context, failure);
    Ok(())
  }

  /// A turn has used its limit. Push mode begins the next one.
  fn read_later(&self, context: &mut ActorContext<'_>) {
    if self.reading.reads_on() {
      let this = context.self_ref();
      this.tell(ChannelReadable, this.no_sender());
    }
  }

  /// Mirrors the case of a `WriteCommand` in `handleWriteMessages`.
  fn write(
    &mut self,
    context: &mut ActorContext<'_>,
    command: &WriteCommand,
    message: &Message,
  ) -> Result<(), ActorError> {
    let refusal = match self.writing.offer(self.uses_resume_writing) {
      | WriteVerdict::Accept => {
        let pending = PendingWrite::start(context, &self.shared, context.sender(), command)?;
        return if self.begin(pending)? { self.write_pending(context) } else { Ok(()) };
      },
      | WriteVerdict::RefuseSuspended => "Dropping write because writing is suspended",
      | WriteVerdict::RefuseFull => "Dropping write because queue is full",
    };
    if self.shared.settings.trace_logging {
      context.log_debug(refusal);
    }
    let cause = IoError::new(IoErrorKind::Other, IoPhase::Write).with_description(refusal);
    let writer = context.sender();
    context.tell(&writer, OriginalCommand(message.clone()).failed(Some(cause)));
    Ok(())
  }

  /// Takes `pending` as the write that is not finished, and answers whether there is one.
  fn begin(&mut self, pending: Option<PendingWrite>) -> Result<bool, ActorError> {
    if let Some(pending) = &pending {
      self.writing.begin(u64::try_from(pending.left()).map_err(ActorError::from)?).map_err(miscounted)?;
    }
    self.pending = pending;
    Ok(self.pending.is_some())
  }

  /// Acknowledges the write that is finished, and answers whether another element follows it.
  fn begin_next(&mut self, context: &mut ActorContext<'_>) -> Result<bool, ActorError> {
    let next = match self.pending.take() {
      | Some(finished) => finished.finish(context, &self.shared)?,
      | None => None,
    };
    self.begin(next)
  }

  /// Writes what the host takes of one element. Mirrors `PendingBufferWrite.doWrite`.
  fn write_pending(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (Some((_, stream)), Some(pending)) = (&mut self.socket, &mut self.pending) else {
      return Ok(());
    };
    let progress = loop {
      let taken = match without_waiting(stream.try_write(pending.chunk())) {
        | Ok(taken) => taken.unwrap_or(0),
        | Err(error) => {
          self.broken(context, error);
          return Ok(());
        },
      };
      trace(context, &self.shared.settings, || format!("Wrote [{taken}] bytes to channel"));
      let progress = self.writing.advance(u64::try_from(taken).map_err(ActorError::from)?).map_err(miscounted)?;
      if !pending.advance(taken) {
        break progress;
      }
    };
    if progress == WriteProgress::Finished && !self.begin_next(context)? {
      return Ok(());
    }
    if let Some((registration, _)) = &mut self.socket {
      if let Err(error) = registration.enable_interest(Interest::Write) {
        self.broken(context, error);
      }
    }
    Ok(())
  }

  fn writable(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.write_pending(context)?;
    if self.writing.is_pending() {
      return Ok(());
    }
    if let Some(end) = self.phase.drained() {
      let closer = self.closer.take();
      self.finish(context, end, closer);
    } else if self.writing.wake_waiter() {
      if let Some(waiter) = self.waiter.take() {
        context.tell(&waiter, TcpEvent::WritingResumed);
      }
    }
    Ok(())
  }

  fn resume_writing(&mut self, context: &mut ActorContext<'_>, message: &Message) {
    let requester = context.sender();
    match self.writing.resume() {
      | ResumeVerdict::Resumed => context.tell(&requester, TcpEvent::WritingResumed),
      | ResumeVerdict::Later => self.waiter = Some(requester),
      | ResumeVerdict::Refuse => context.tell(&requester, OriginalCommand(message.clone()).failed(None)),
    }
  }

  fn close(&mut self, context: &mut ActorContext<'_>, command: CloseCommand, message: &Message) {
    let end = match command {
      | CloseCommand::Close => ConnectionEnd::Close,
      | CloseCommand::Abort => ConnectionEnd::Abort,
    };
    let closer = context.sender();
    if self.end(context, end, Some(closer)) == EndVerdict::Ignore {
      context.unhandled(message.clone());
    }
  }

  /// Mirrors `handleClose`.
  fn end(&mut self, context: &mut ActorContext<'_>, end: ConnectionEnd, closer: Option<ActorRef>) -> EndVerdict {
    let verdict = self.phase.end(end, self.writing.is_pending());
    match verdict {
      | EndVerdict::Ignore => {},
      | EndVerdict::Drain => {
        // The handler may end now, and the write is finished all the same.
        self.unsign_death_pact(context);
        self.closer = closer;
      },
      | EndVerdict::CloseNow => self.finish(context, end, closer),
    }
    verdict
  }

  /// Mirrors `doCloseConnection`.
  fn finish(&mut self, context: &mut ActorContext<'_>, end: ConnectionEnd, closer: Option<ActorRef>) {
    let (event, mode) = match end {
      | ConnectionEnd::Close => (ConnectionClosed::Closed, CloseMode::Graceful),
      | ConnectionEnd::Abort => (ConnectionClosed::Aborted, CloseMode::Abort),
      | ConnectionEnd::Peer => (ConnectionClosed::PeerClosed, CloseMode::Graceful),
    };
    let parties = [self.handler.clone()].into_iter().chain(closer).collect();
    self.stop_with(context, parties, Message::new(event), mode);
  }

  /// Mirrors `handleError`.
  fn broken(&mut self, context: &mut ActorContext<'_>, error: IoError) {
    context.log_debug(&format!("Closing connection due to IO error {error}"));
    let event = Message::new(ConnectionClosed::ErrorClosed(error));
    self.stop_with(context, vec![self.handler.clone()], event, CloseMode::Graceful);
  }

  /// Closes the socket and stops then. Mirrors `stopWith`.
  fn stop_with(&mut self, context: &mut ActorContext<'_>, parties: Vec<ActorRef>, event: Message, mode: CloseMode) {
    self.phase.fail();
    self.ending = Some(Ending { parties, event });
    self.unsign_death_pact(context);
    let this = context.self_ref();
    match &self.socket {
      | Some((registration, _)) => {
        registration.cancel_and_close(mode, move || this.tell(Unregistered, this.no_sender()));
      },
      | None => context.stop(&this),
    }
  }

  /// Tells who waits for the end, once the socket is closed. Mirrors `postStop`.
  ///
  /// A parent can stop the actor while the host still closes the socket, so the notice waits for the host.
  pub(super) fn stopped(&mut self, context: &mut ActorContext<'_>) {
    let writer = self.pending.take().map(|pending| pending.commander);
    let ending = self.ending.take();
    let is_refusal = ending.as_ref().is_some_and(|ending| ending.event.is::<TcpEvent>());
    let this = context.self_ref();
    let notify = move || {
      let Some(Ending { parties, event }) = ending else {
        return;
      };
      let mut told: Vec<ActorRef> = Vec::new();
      for party in writer.into_iter().chain(parties) {
        if !told.contains(&party) {
          party.send_message(event.clone(), this.clone());
          told.push(party);
        }
      }
    };
    match self.socket.take() {
      | Some((registration, _)) if !is_refusal => registration.cancel_and_close(CloseMode::Abort, notify),
      | socket => {
        notify();
        drop(socket);
      },
    }
  }
}

/// Logs what a socket did, with `trace-logging` only.
fn trace(context: &mut ActorContext<'_>, settings: &TcpSettings, event: impl FnOnce() -> String) {
  if settings.trace_logging {
    context.log_debug(&event());
  }
}

/// Reads into `part`, and returns `None` at the end of the stream.
fn read_part(stream: &mut dyn TcpStreamChannel, part: &mut [u8]) -> Result<Option<usize>, IoError> {
  if part.is_empty() {
    return Ok(Some(0));
  }
  let read = without_waiting(stream.try_read(part))?;
  Ok(if read == Some(0) { None } else { Some(read.unwrap_or(0)) })
}

/// Returns `None` when the host can do nothing now.
fn without_waiting(done: Result<usize, IoError>) -> Result<Option<usize>, IoError> {
  match done {
    | Err(error) if error.kind() == IoErrorKind::WouldBlock => Ok(None),
    | done => done.map(Some),
  }
}

/// The transport broke its contract, so the actor fails and the socket is closed.
fn miscounted(_: WriteProgressError) -> ActorError {
  ActorError::message("the host took more bytes than it got")
}
