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

use std::{collections::VecDeque, sync::Arc};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpObserver};

use super::{NodeKey, Notifications, Stage};
use crate::testconductor::throttle_domain::{Direction, ThrottleMode};

/// One end of a connection (`ThrottledAssociation`, `ThrottlerHandle`).
pub(super) struct Endpoint {
  /// The node of this end.
  pub(super) node: NodeKey,
  /// The node of the other end.
  pub(super) peer: NodeKey,
  /// The number of the other end.
  pub(super) other: u64,
  pub(super) stage: Stage,
  pub(super) outbound: ThrottleMode,
  inbound: ThrottleMode,
  /// What the throttle holds back (`throttledMessages`).
  throttled: VecDeque<Vec<u8>>,
  /// When the first of them goes on. `u64::MAX` means not before a command or a stream comes.
  due_nanos: u64,
  /// A write that the throttle has refused.
  pub(super) refused: Option<Vec<u8>>,
  /// What has arrived and waits for a read.
  arrived: VecDeque<Vec<u8>>,
  wants_read: bool,
  /// Whether the peer has ended its output. A read finds that after all bytes.
  peer_closed: bool,
  /// Whether a read has found the end of the peer (`peerClosed` in `TcpConnection.scala:315`).
  pub(super) peer_end_read: bool,
  /// The command that waits for the refused write (`closingWithPendingWrite` in
  /// `TcpConnection.scala:125-148`).
  pub(super) closing: Option<ConnectionCloseCommand>,
  pub(super) output_closed: bool,
  /// Whether the last event is there.
  pub(super) finished: bool,
  events: VecDeque<ConnectionEvent>,
  /// The stream of this end, once there is one.
  observer: Option<Arc<dyn RemoteTcpObserver>>,
}

fn length(bytes: &[u8]) -> u32 {
  u32::try_from(bytes.len()).unwrap_or(u32::MAX)
}

impl Endpoint {
  /// The end of the node that connects.
  pub(super) fn outbound(node: NodeKey, peer: NodeKey, other: u64, observer: Arc<dyn RemoteTcpObserver>) -> Self {
    Self { stage: Stage::Throttling, observer: Some(observer), ..Self::inbound(node, peer, other) }
  }

  /// The end of the node that listens, which does not know the connection yet.
  pub(super) const fn inbound(node: NodeKey, peer: NodeKey, other: u64) -> Self {
    Self {
      node,
      peer,
      other,
      stage: Stage::WaitMode,
      outbound: ThrottleMode::Unthrottled,
      inbound: ThrottleMode::Unthrottled,
      throttled: VecDeque::new(),
      due_nanos: u64::MAX,
      refused: None,
      arrived: VecDeque::new(),
      wants_read: false,
      peer_closed: false,
      peer_end_read: false,
      closing: None,
      output_closed: false,
      finished: false,
      events: VecDeque::new(),
      observer: None,
    }
  }

  /// What has come so far goes on: the first payload at once, and the others by the throttle
  /// (`ThrottlerTransportAdapter.scala:517-525,551-560`).
  pub(super) fn register(&mut self, now: u64, observer: Arc<dyn RemoteTcpObserver>, told: &mut Notifications) {
    self.stage = Stage::Throttling;
    if !self.events.is_empty() {
      told.add(&observer);
    }
    self.observer = Some(observer);
    self.due_nanos = now;
    self.dequeue(now, told);
  }

  pub(super) fn into_observer(self) -> Option<Arc<dyn RemoteTcpObserver>> {
    self.observer
  }

  pub(super) fn poll_event(&mut self) -> Option<ConnectionEvent> {
    self.events.pop_front()
  }

  pub(super) fn report(&mut self, event: ConnectionEvent, told: &mut Notifications) {
    self.events.push_back(event);
    if let Some(observer) = &self.observer {
      told.add(observer);
    }
  }

  /// Reports `event` as the last one. What waits for the throttle or for a read is lost.
  pub(super) fn finish(&mut self, event: ConnectionEvent, told: &mut Notifications) {
    if self.finished {
      return;
    }
    self.finished = true;
    self.refused = None;
    self.closing = None;
    self.wants_read = false;
    self.throttled.clear();
    self.arrived.clear();
    self.report(event, told);
  }

  /// The peer has ended its output. What the throttle holds back is lost
  /// (`ThrottlerTransportAdapter.scala:570-571`).
  pub(super) fn peer_closes(&mut self, told: &mut Notifications) {
    self.peer_closed = true;
    self.throttled.clear();
    self.read(told);
  }

  /// Before there is a stream, the mode for what this end receives is only kept
  /// (`ThrottlerTransportAdapter.scala:367-377,503-504,539-546,564-569`).
  pub(super) fn rule(&mut self, now: u64, mode: ThrottleMode, direction: Direction, told: &mut Notifications) {
    if direction.includes(Direction::Send) {
      self.outbound = mode;
    }
    if direction.includes(Direction::Receive) {
      self.inbound = mode;
      if self.stage != Stage::Throttling {
        return;
      }
      if mode == ThrottleMode::Blackhole {
        self.throttled.clear();
      }
      self.schedule(now);
      self.dequeue(now, told);
    }
  }

  /// `ThrottlerTransportAdapter.scala:499-502,517-520,591-609`.
  pub(super) fn arrive(&mut self, now: u64, bytes: Vec<u8>, told: &mut Notifications) {
    let is_dropped = self.stage == Stage::Throttling && self.inbound == ThrottleMode::Blackhole;
    if self.finished || is_dropped {
      return;
    }
    if self.stage != Stage::Throttling || !self.throttled.is_empty() {
      self.throttled.push_back(bytes);
      return;
    }
    let consumption = self.inbound.try_consume(now, length(&bytes));
    if consumption.admitted {
      self.inbound = consumption.next;
      self.deliver(bytes, told);
    } else {
      self.throttled.push_back(bytes);
      self.schedule(now);
      self.dequeue(now, told);
    }
  }

  fn schedule(&mut self, now: u64) {
    if self.inbound == ThrottleMode::Blackhole {
      self.due_nanos = u64::MAX;
    } else if let Some(head) = self.throttled.front() {
      self.due_nanos = now.saturating_add(self.inbound.nanos_to_available(now, length(head)));
    }
  }

  /// The payload that is due goes on whether or not there are tokens for it
  /// (`ThrottlerTransportAdapter.scala:551-560,611-615`).
  pub(super) fn dequeue(&mut self, now: u64, told: &mut Notifications) {
    while self.due_nanos <= now {
      let Some(bytes) = self.throttled.pop_front() else { return };
      self.inbound = self.inbound.try_consume(now, length(&bytes)).next;
      self.deliver(bytes, told);
      self.schedule(now);
    }
  }

  fn deliver(&mut self, bytes: Vec<u8>, told: &mut Notifications) {
    self.arrived.push_back(bytes);
    self.read(told);
  }

  pub(super) fn resume_reading(&mut self, told: &mut Notifications) {
    self.wants_read = !self.finished;
    self.read(told);
  }

  /// Gives a read that waits the oldest bytes, or the end of the peer. That end confirms the one of this
  /// side (`TcpConnection.scala:297-303`).
  fn read(&mut self, told: &mut Notifications) {
    if !self.wants_read {
      return;
    }
    if let Some(bytes) = self.arrived.pop_front() {
      self.wants_read = false;
      self.report(ConnectionEvent::Received(bytes), told);
    } else if self.peer_closed && self.output_closed {
      self.finish(ConnectionEvent::ConfirmedClosed, told);
    } else if self.peer_closed && !self.peer_end_read {
      self.wants_read = false;
      self.peer_end_read = true;
      self.report(ConnectionEvent::PeerClosed, told);
    }
  }

  /// The time of the next payload that is held back.
  pub(super) fn next_due(&self) -> Option<u64> {
    self.throttled.front().map(|_| self.due_nanos).filter(|due| *due != u64::MAX)
  }
}
