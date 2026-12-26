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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/OutboundHandshakeSpec.scala`
//! (Pekko v2.0.0) onto `ArteryAssociation`, driven in virtual time.

extern crate fraktor_remote_testkit;

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  rc::Rc,
  time::Duration,
};

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::{
    ArteryAssociation, AssociationState, HandshakeMessage, HandshakeOutlet, HandshakeSettings, OutboundItem,
  },
};
use fraktor_remote_kernel_domain::handshake::HandshakePhase;
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Out {
  Req(HandshakeReq),
  Msg(&'static str),
}

#[derive(Clone, Default)]
struct Downstream(Rc<RefCell<VecDeque<Out>>>);

impl HandshakeOutlet<&'static str> for Downstream {
  fn push(&mut self, item: OutboundItem<&'static str>) {
    self.0.borrow_mut().push_back(match item {
      | OutboundItem::HandshakeReq(request) => Out::Req(request),
      | OutboundItem::User(message) => Out::Msg(message),
    });
  }
}

/// The due time of a timer and the interval of a periodic one.
type Timer = (u64, Option<u64>);

/// Scheduled timers by key, in virtual time.
#[derive(Clone, Default)]
struct Scheduler {
  now: Rc<Cell<u64>>,
  timers: Rc<RefCell<BTreeMap<TimerKey, Timer>>>,
}

impl RemoteTimerPort for Scheduler {
  fn schedule_once(&mut self, key: TimerKey, delay: Duration) {
    self.timers.borrow_mut().insert(key, (self.now.get() + delay.as_nanos() as u64, None));
  }

  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration) {
    let interval = interval.as_nanos() as u64;
    self.timers.borrow_mut().insert(key, (self.now.get() + interval, Some(interval)));
  }

  fn cancel(&mut self, key: TimerKey) {
    self.timers.borrow_mut().remove(&key);
  }
}

impl RemoteClockPort for Scheduler {
  fn now_nanos(&self) -> u64 {
    self.now.get()
  }
}

type Association = ArteryAssociation<&'static str, Downstream, Scheduler, Scheduler>;

fn address_a() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1)
}

fn address_b() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2)
}

fn handshake_req() -> Out {
  Out::Req(HandshakeReq::new(address_a(), address_b().address().clone()))
}

const fn millis(value: u64) -> Duration {
  Duration::from_millis(value)
}

/// `TestSource -> OutboundHandshake -> TestSink` with the probes' demand and buffer.
struct Stream {
  association: Association,
  downstream: Downstream,
  scheduler: Scheduler,
  requested: usize,
  upstream: VecDeque<&'static str>,
}

impl Stream {
  fn setup(state: AssociationState, settings: HandshakeSettings) -> Self {
    let (downstream, scheduler) = (Downstream::default(), Scheduler::default());
    let association = Association::new(
      address_a(),
      address_b().address().clone(),
      settings,
      state,
      downstream.clone(),
      scheduler.clone(),
      scheduler.clone(),
    );
    Self { association, downstream, scheduler, requested: 0, upstream: VecDeque::new() }
  }

  fn settings(timeout: u64, retry: u64, inject: u64, liveness: Option<u64>) -> HandshakeSettings {
    HandshakeSettings {
      timeout: millis(timeout),
      retry_interval: millis(retry),
      inject_interval: millis(inject),
      liveness_probe_interval: liveness.map(millis),
    }
  }

  fn defaults() -> HandshakeSettings {
    Self::settings(5000, 10_000, 10_000, None)
  }

  /// Lets the stage react: it pulls while downstream has demand and pushes what it may.
  fn pump(&mut self) {
    loop {
      let before = self.downstream.0.borrow().len();
      if self.requested > 0 && !self.association.has_demand() {
        self.association.pull();
      }
      if !self.association.has_offer() {
        if let Some(message) = self.upstream.pop_front() {
          self.association.offer(message).expect("the lane takes the offer");
        }
      }
      self.association.push_next();
      let pushed = self.downstream.0.borrow().len() - before;
      self.requested -= pushed.min(self.requested);
      if pushed == 0 {
        break;
      }
    }
  }

  fn request(&mut self, n: usize) {
    self.requested += n;
    self.pump();
  }

  fn send_next(&mut self, message: &'static str) {
    self.upstream.push_back(message);
    self.pump();
  }

  /// `inboundContext.completeHandshake(addressB)`.
  fn complete_handshake(&mut self) {
    let response = HandshakeMessage::Response(HandshakeRsp::new(address_b()));
    assert!(self.association.receive_handshake(response, true), "the reply of the peer is admitted");
    assert!(self.association.complete_handshake().is_none(), "a response is not answered");
    self.association.finish_callback();
    self.pump();
  }

  /// Advances virtual time, firing timers in due order.
  fn advance(&mut self, by: Duration) {
    let target = self.scheduler.now.get() + by.as_nanos() as u64;
    loop {
      let next = self
        .scheduler
        .timers
        .borrow()
        .iter()
        .filter(|(_, (due, _))| *due <= target)
        .min_by_key(|(_, (due, _))| *due)
        .map(|(key, timer)| (*key, *timer));
      let Some((key, (due, interval))) = next else {
        break;
      };
      self.scheduler.now.set(due);
      match interval {
        | Some(interval) => {
          self.scheduler.timers.borrow_mut().insert(key, (due + interval, Some(interval)));
        },
        | None => {
          self.scheduler.timers.borrow_mut().remove(&key);
        },
      }
      self.association.on_timer(key);
      self.pump();
    }
    self.scheduler.now.set(target);
  }

  fn expect_next(&mut self, expected: Out) {
    let mut waited = Duration::ZERO;
    while self.downstream.0.borrow().is_empty() && waited < Duration::from_secs(3) {
      self.advance(millis(10));
      waited += millis(10);
    }
    assert_eq!(self.downstream.0.borrow_mut().pop_front(), Some(expected));
  }

  fn expect_no_message(&mut self, duration: Duration) {
    self.advance(duration);
    assert_eq!(self.downstream.0.borrow_mut().pop_front(), None);
  }

  fn cancel(&mut self) {
    self.association.cancel();
  }
}

#[test]
fn send_handshake_req_when_first_pulled() {
  let mut stream = Stream::setup(AssociationState::new(), Stream::defaults());
  stream.request(10);
  stream.expect_next(handshake_req());
  stream.cancel();
}

#[test]
fn send_handshake_req_also_when_unique_remote_address_future_completed_at_startup() {
  let mut stream = Stream::setup(AssociationState::with_peer(address_b().uid()), Stream::defaults());
  stream.send_next("msg1");
  stream.request(10);
  stream.expect_next(handshake_req());
  stream.expect_next(Out::Msg("msg1"));
  stream.cancel();
}

#[test]
fn timeout_if_handshake_not_completed() {
  let mut stream = Stream::setup(AssociationState::new(), Stream::settings(200, 10_000, 10_000, None));
  stream.request(1);
  stream.expect_next(handshake_req());
  stream.advance(millis(200));
  assert_eq!(stream.association.phase(), HandshakePhase::TimedOut, "HandshakeTimeoutException");
}

#[test]
fn retry_handshake_req() {
  let mut stream = Stream::setup(AssociationState::new(), Stream::settings(5000, 100, 10_000, None));
  stream.request(10);
  stream.expect_next(handshake_req());
  stream.expect_next(handshake_req());
  stream.expect_next(handshake_req());
  stream.cancel();
}

#[test]
fn not_deliver_messages_from_upstream_until_handshake_completed() {
  let mut stream = Stream::setup(AssociationState::new(), Stream::defaults());
  stream.request(10);
  stream.expect_next(handshake_req());
  stream.send_next("msg1");
  stream.expect_no_message(millis(200));
  stream.complete_handshake();
  stream.expect_next(Out::Msg("msg1"));
  stream.send_next("msg2");
  stream.expect_next(Out::Msg("msg2"));
  stream.cancel();
}

#[test]
fn inject_handshake_req() {
  let mut stream = Stream::setup(AssociationState::new(), Stream::settings(5000, 10_000, 500, None));
  stream.request(10);
  stream.send_next("msg1");
  stream.expect_next(handshake_req());
  stream.complete_handshake();
  stream.expect_next(Out::Msg("msg1"));
  stream.expect_no_message(millis(600));
  stream.send_next("msg2");
  stream.send_next("msg3");
  stream.send_next("msg4");
  stream.expect_next(handshake_req());
  stream.expect_next(Out::Msg("msg2"));
  stream.expect_next(Out::Msg("msg3"));
  stream.expect_next(Out::Msg("msg4"));
  stream.expect_no_message(millis(600));
  stream.cancel();
}

#[test]
fn send_handshake_req_for_liveness_probing() {
  let mut stream = Stream::setup(AssociationState::new(), Stream::settings(5000, 10_000, 10_000, Some(200)));
  stream.request(10);
  stream.expect_next(handshake_req());
  stream.complete_handshake();
  stream.expect_next(handshake_req());
  stream.expect_next(handshake_req());
  stream.cancel();
}
