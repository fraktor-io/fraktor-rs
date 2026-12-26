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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/InboundHandshakeSpec.scala`
//! (Pekko v2.0.0) onto the inbound admission of `ArteryAssociation`.

extern crate fraktor_remote_testkit;

use std::{cell::RefCell, rc::Rc, time::Duration};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::CompressionMessage,
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem,
  },
};
use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};

#[derive(Clone, Default)]
struct ReplyProbe(Rc<RefCell<Vec<HandshakeRsp>>>);

impl HandshakeOutlet<&'static str> for ReplyProbe {
  fn push(&mut self, _item: OutboundItem<&'static str>) {}
}

impl ControlSender for ReplyProbe {
  fn send_control(&mut self, reply: HandshakeReply) {
    self.0.borrow_mut().push(reply.into_response());
  }

  fn send_compression(&mut self, message: &CompressionMessage) {
    panic!("a handshake test shares no table: {message:?}");
  }
}

struct NoTimers;

impl RemoteTimerPort for NoTimers {
  fn schedule_once(&mut self, _key: TimerKey, _delay: Duration) {}

  fn schedule_with_fixed_delay(&mut self, _key: TimerKey, _interval: Duration) {}

  fn cancel(&mut self, _key: TimerKey) {}
}

struct Epoch;

impl RemoteClockPort for Epoch {
  fn now_nanos(&self) -> u64 {
    0
  }
}

fn address_a() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1)
}

fn address_b() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2)
}

/// The control stream of system B: `InboundHandshake(inControlStream = true)` in front of a sink.
struct Stream {
  association: ArteryAssociation<&'static str, ReplyProbe, NoTimers, Epoch>,
  replies: ReplyProbe,
  downstream: Vec<&'static str>,
}

enum Inbound {
  Req(HandshakeReq),
  Msg(&'static str),
}

impl Stream {
  fn setup() -> Self {
    let replies = ReplyProbe::default();
    let association = ArteryAssociation::new(
      address_b(),
      address_a().address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
      AssociationState::new(),
      replies.clone(),
      NoTimers,
      Epoch,
    );
    Self { association, replies, downstream: Vec::new() }
  }

  /// `upstream.sendNext`: every envelope comes from `addressA.uid`.
  fn send_next(&mut self, inbound: Inbound) {
    match inbound {
      | Inbound::Req(request) => {
        if self.association.receive_handshake(HandshakeMessage::Request(request), true) {
          if let Some(reply) = self.association.complete_handshake() {
            self.association.outlet_mut().send_control(reply);
          }
          self.association.finish_callback();
        }
      },
      | Inbound::Msg(message) => {
        if self.association.admit_user(address_a().uid()) {
          self.downstream.push(message);
        }
      },
    }
  }
}

fn handshake_req() -> Inbound {
  Inbound::Req(HandshakeReq::new(address_a(), address_b().address().clone()))
}

#[test]
fn send_handshake_rsp_as_reply_to_handshake_req() {
  let mut stream = Stream::setup();
  stream.send_next(handshake_req());
  stream.send_next(Inbound::Msg("msg1"));
  assert_eq!(stream.replies.0.borrow().as_slice(), [HandshakeRsp::new(address_b())]);
  assert_eq!(stream.downstream, ["msg1"]);
}

#[test]
fn complete_remote_unique_address_when_receiving_handshake_req() {
  let mut stream = Stream::setup();
  stream.send_next(handshake_req());
  stream.send_next(Inbound::Msg("msg1"));
  assert_eq!(stream.downstream, ["msg1"]);
  assert_eq!(stream.association.state().peer_uid(), Some(address_a().uid()));
}

#[test]
fn drop_message_from_unknown_receiving_system_restarted() {
  let mut stream = Stream::setup();
  stream.send_next(Inbound::Msg("msg17"));
  assert!(stream.downstream.is_empty(), "messages from unknown are dropped");
  stream.send_next(handshake_req());
  stream.send_next(Inbound::Msg("msg18"));
  assert_eq!(stream.replies.0.borrow().as_slice(), [HandshakeRsp::new(address_b())]);
  assert_eq!(stream.downstream, ["msg18"]);
  stream.send_next(Inbound::Msg("msg19"));
  assert_eq!(stream.downstream, ["msg18", "msg19"]);
}
