// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The DNS client that asks over TCP.

use alloc::format;
use alloc::vec::Vec;
use core::net::SocketAddr;

use fraktor_actor_domain::dns::tcp_frame::{FrameStep, LengthPrefix};

use super::TcpDnsClientError;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dispatch_settings::MailboxRequirement;
use crate::kernel::actor::logging::{LogLevel, LogPublisher};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props, Terminated};
use crate::kernel::bytes::byte_string::ByteString;
use crate::kernel::io::dns::client::Answer;
use crate::kernel::io::dns::{Message as DnsMessage, ResponseCode, WireFormatError};
use crate::kernel::io::tcp::protocol::{
  CommandFailed, Connect, ConnectionClosed, Register, TcpCommand, TcpEvent, Write,
};
use crate::kernel::message::Message;

/// What the client does with a query.
enum Phase {
  /// There is no connection. The next query asks for one.
  Idle,
  /// The queries wait for the connection.
  Connecting,
  /// The queries are written at once.
  Ready {
    connection: ActorRef,
    /// The part of the next response that has come.
    buffer: ByteString,
  },
}

/// Sends each [`dns::Message`](DnsMessage) that it gets to one name server over TCP, and tells another actor
/// the [`Answer`]s.
///
/// Mirrors `org.apache.pekko.io.dns.internal.TcpDnsClient`. The first query opens a connection, which serves
/// the later ones until the name server closes it. The client does not match the answers with the queries. It
/// fails with a [`TcpDnsClientError`] when the connection is not made or breaks, and with a
/// [`WireFormatError`] when it cannot read a response.
///
/// Make one with [`props`](Self::props).
pub struct TcpDnsClient {
  tcp: ActorRef,
  name_server: SocketAddr,
  answer_recipient: ActorRef,
  phase: Phase,
  log: LogPublisher,
}

impl TcpDnsClient {
  /// Returns the recipe of a client of `name_server`. `tcp` is the manager of `IO(Tcp)`, and
  /// `answer_recipient` gets the answers.
  #[must_use]
  pub fn props(tcp: ActorRef, name_server: SocketAddr, answer_recipient: ActorRef) -> Props {
    Props::with_context(move |context| Self {
      tcp: tcp.clone(),
      name_server,
      answer_recipient: answer_recipient.clone(),
      phase: Phase::Idle,
      log: LogPublisher::for_actor(context),
    })
  }

  /// Returns the two bytes that stand before a message of `length` bytes.
  ///
  /// Mirrors `TcpDnsClient.encodeLength`.
  #[must_use]
  pub fn encode_length(length: usize) -> ByteString {
    ByteString::from_iterator(LengthPrefix::of_length(length).bytes())
  }

  /// Returns the length that the first two bytes of `data` stand for, or `None` when there are fewer.
  ///
  /// Mirrors `TcpDnsClient.decodeLength`.
  #[must_use]
  pub fn decode_length(data: &ByteString) -> Option<usize> {
    prefix_of(data).map(LengthPrefix::length)
  }

  /// Handles a message while there is no connection.
  fn receive_idle(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if !message.is::<DnsMessage>() {
      context.unhandled(message);
      return Ok(());
    }
    context.stash()?;
    self.log.log(LogLevel::Debug, "Connecting to [{}]", &[self.name_server]);
    context.tell(&self.tcp, TcpCommand::Connect(Connect::new(self.name_server)));
    self.phase = Phase::Connecting;
    Ok(())
  }

  fn receive_connecting(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<TcpEvent>() {
      | Some(TcpEvent::CommandFailed(failed)) if is_connect(failed) => {
        let (name_server, cause) = (self.name_server, failed.cause().cloned());
        return Err(TcpDnsClientError::ConnectFailed { name_server, cause }.into());
      },
      | Some(TcpEvent::Connected { .. }) => {
        self.log.log(LogLevel::Debug, "Connected to TCP address [{}]", &[self.name_server]);
        let connection = context.sender();
        self.phase = Phase::Ready { connection: connection.clone(), buffer: ByteString::empty() };
        context.watch(&connection)?;
        let this = context.self_ref();
        context.tell(&connection, TcpCommand::Register(Register::new(this)));
        context.unstash_all();
      },
      | _ if message.is::<DnsMessage>() => context.stash()?,
      | _ => context.unhandled(message),
    }
    Ok(())
  }

  fn receive_ready(
    &mut self,
    context: &mut ActorContext<'_>,
    connection: &ActorRef,
    message: Message,
  ) -> Result<(), ActorError> {
    if let Some(query) = message.downcast_ref::<DnsMessage>() {
      let bytes = query.write();
      let framed = Self::encode_length(bytes.len()).concat(&bytes);
      context.tell(connection, TcpCommand::Write(Write::new(framed).into()));
      return Ok(());
    }
    match message.downcast_ref::<TcpEvent>() {
      | Some(TcpEvent::CommandFailed(failed)) if is_write(failed) => {
        return Err(TcpDnsClientError::WriteFailed { cause: failed.cause().cloned() }.into());
      },
      | Some(TcpEvent::Received(new_data)) => return self.received(context, new_data),
      | _ => {},
    }
    if matches!(message.downcast_ref(), Some(ConnectionClosed::PeerClosed)) {
      context.unwatch(connection);
      self.phase = Phase::Idle;
      return Ok(());
    }
    if message.downcast_ref::<Terminated>().is_some_and(|terminated| terminated.target() == connection) {
      return Err(TcpDnsClientError::ConnectionTerminated.into());
    }
    context.unhandled(message);
    Ok(())
  }

  /// Answers the first response when all of it has come.
  ///
  /// As in the original, the client sends itself the bytes after that response. So a message that is
  /// already in the mailbox comes first. When the response cannot be read, `buffer` stays as it was before
  /// `new_data`, so a client that is resumed goes on from there.
  fn received(&mut self, context: &mut ActorContext<'_>, new_data: &ByteString) -> Result<(), ActorError> {
    let Phase::Ready { buffer, .. } = &mut self.phase else {
      return Ok(());
    };
    let data = buffer.concat(new_data);
    let step = FrameStep::after(data.len(), prefix_of(&data));
    if step == FrameStep::WaitForMore {
      *buffer = data;
      return Ok(());
    }
    let answer = Self::parse_response(&self.log, &data.drop(LengthPrefix::SIZE))?;
    context.tell(&self.answer_recipient, answer);
    *buffer = ByteString::empty();
    if let FrameStep::AnswerAndGoOn(next) = step {
      let this = context.self_ref();
      context.tell(&this, TcpEvent::Received(data.drop(next)));
    }
    Ok(())
  }

  /// Reads the response at the start of `data`.
  fn parse_response(log: &LogPublisher, data: &ByteString) -> Result<Answer, WireFormatError> {
    let response = DnsMessage::parse(&data.to_vec())?;
    if log.is_debug_enabled() {
      log.log(LogLevel::Debug, "Decoded TCP DNS response [{}]", &[format!("{response:?}")]);
    }
    if response.flags().is_truncated() {
      log.log::<&str>(LogLevel::Warning, "TCP DNS response truncated", &[]);
    }
    let id = response.id().cast_signed();
    if response.flags().response_code()? != ResponseCode::Success {
      return Ok(Answer::new(id, Vec::new()));
    }
    let [records, additional_records] = [response.answer_records(), response.additional_records()]
      .map(|records| records.iter().map(|record| record.decoded().clone()).collect());
    Ok(Answer::new(id, records).with_additional_records(additional_records))
  }
}

impl Actor for TcpDnsClient {
  /// Mirrors `Stash`, which needs a mailbox that takes messages back at its front.
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Deque)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &self.phase {
      | Phase::Idle => self.receive_idle(context, message),
      | Phase::Connecting => self.receive_connecting(context, message),
      | Phase::Ready { connection, .. } => {
        let connection = connection.clone();
        self.receive_ready(context, &connection, message)
      },
    }
  }
}

fn prefix_of(data: &ByteString) -> Option<LengthPrefix> {
  Some(LengthPrefix::new(data.get(0)?, data.get(1)?))
}

fn is_connect(failed: &CommandFailed) -> bool {
  matches!(failed.command().downcast_ref(), Some(TcpCommand::Connect(_)))
}

fn is_write(failed: &CommandFailed) -> bool {
  matches!(failed.command().downcast_ref(), Some(TcpCommand::Write(_)))
}
