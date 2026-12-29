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

use std::{collections::BTreeMap, sync::Arc};

use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_remote_port::tcp::{ConnectionAcceptor, ConnectionCloseCommand, ConnectionEvent, RemoteTcpObserver};

use super::{Endpoint, NodeKey, Notifications, Stage};
use crate::testconductor::throttle_domain::{Direction, ThrottleMode};

const RESET: &str = "Connection reset by peer";

/// The listeners, the connections, and the rules of a network (`ThrottlerManager`).
#[derive(Default)]
pub(super) struct Switchboard {
  pub(super) listeners: BTreeMap<NodeKey, Arc<dyn ConnectionAcceptor>>,
  /// The controllers of the test conductors, which the players look for.
  pub(super) controllers: BTreeMap<NodeKey, WeakActorRef>,
  /// The last command to each node about each other one (`throttlingModes`).
  rules: BTreeMap<(NodeKey, NodeKey), (ThrottleMode, Direction)>,
  ends: BTreeMap<u64, Endpoint>,
  last_number: u64,
}

impl Switchboard {
  /// Connects `from` to `to`, and returns the number of the end of `from`, or nothing if nobody listens
  /// (`ThrottlerTransportAdapter.scala:305-311,339-342`).
  pub(super) fn connect(
    &mut self,
    now: u64,
    (from, client): (&NodeKey, &Arc<dyn RemoteTcpObserver>),
    to: &NodeKey,
  ) -> Option<(u64, Notifications)> {
    if !self.listeners.contains_key(to) {
      return None;
    }
    let mut told = Notifications::default();
    let (near, far) = (self.last_number + 1, self.last_number + 2);
    self.last_number = far;
    self.ends.insert(near, Endpoint::outbound(from.clone(), to.clone(), far, Arc::clone(client)));
    self.ends.insert(far, Endpoint::inbound(to.clone(), from.clone(), near));
    for (number, key) in [(near, (from.clone(), to.clone())), (far, (to.clone(), from.clone()))] {
      let (mode, direction) = self.rules.get(&key).copied().unwrap_or((ThrottleMode::Unthrottled, Direction::Both));
      self.command(now, number, (mode, direction), &mut told);
    }
    Some((near, told))
  }

  /// `ThrottlerTransportAdapter.scala:367-377`. A new connection to a node waits for the first command for
  /// what the node receives, which hands it to the listener or ends it (`:499-515`).
  fn command(&mut self, now: u64, number: u64, (mode, direction): (ThrottleMode, Direction), told: &mut Notifications) {
    let Some(end) = self.ends.get_mut(&number) else { return };
    end.rule(now, mode, direction, told);
    if end.stage != Stage::WaitMode || !direction.includes(Direction::Receive) {
      return;
    }
    match self.listeners.get(&end.node).filter(|_| mode != ThrottleMode::Blackhole) {
      | Some(acceptor) => {
        end.stage = Stage::WaitUpstreamListener;
        told.accept(Arc::clone(acceptor), number);
      },
      | None => self.end(number, ConnectionEvent::Closed, told),
    }
  }

  /// Gives the end that a listener has got to its stream (`ThrottlerTransportAdapter.scala:517-525`).
  pub(super) fn register(&mut self, now: u64, number: u64, observer: Arc<dyn RemoteTcpObserver>) -> Notifications {
    let mut told = Notifications::default();
    if let Some(end) = self.ends.get_mut(&number) {
      end.register(now, observer, &mut told);
    }
    told
  }

  fn between(&self, node: &NodeKey, peer: &NodeKey) -> Vec<u64> {
    let ends = self.ends.iter();
    ends.filter(|(_, end)| end.node == *node && end.peer == *peer).map(|(number, _)| *number).collect()
  }

  /// `ThrottlerTransportAdapter.scala:313-323`.
  pub(super) fn set_throttle(
    &mut self,
    now: u64,
    (node, peer): (&NodeKey, &NodeKey),
    direction: Direction,
    mode: ThrottleMode,
  ) -> Notifications {
    let mut told = Notifications::default();
    self.rules.insert((node.clone(), peer.clone()), (mode, direction));
    for number in self.between(node, peer) {
      self.command(now, number, (mode, direction), &mut told);
      self.retry(now, number, &mut told);
    }
    told
  }

  /// A side that closes writes nothing more (`TcpConnection.scala:125-158`).
  pub(super) fn write(&mut self, now: u64, number: u64, bytes: Vec<u8>) -> Notifications {
    let mut told = Notifications::default();
    if self.ends.get(&number).is_some_and(|end| end.closing.is_none() && !end.output_closed) {
      self.pass(now, number, bytes, &mut told);
    }
    told
  }

  /// `ThrottlerTransportAdapter.scala:667-682`. A refused write gets its acknowledgement once it goes on.
  fn pass(&mut self, now: u64, number: u64, bytes: Vec<u8>, told: &mut Notifications) {
    let Some(end) = self.ends.get(&number).filter(|end| !end.finished) else { return };
    let is_heard = self.ends.get(&end.other).is_some_and(|peer| !peer.finished);
    let Some(end) = self.ends.get_mut(&number) else { return };
    if !is_heard {
      end.finish(ConnectionEvent::ErrorClosed(RESET.to_owned()), told);
      return;
    }
    let is_dropped = end.outbound == ThrottleMode::Blackhole;
    let consumption = end.outbound.try_consume(now, u32::try_from(bytes.len()).unwrap_or(u32::MAX));
    if !consumption.admitted && !is_dropped {
      end.refused = Some(bytes);
      return;
    }
    end.outbound = consumption.next;
    end.report(ConnectionEvent::WriteAck, told);
    let other = end.other;
    if let Some(peer) = self.ends.get_mut(&other).filter(|_| !is_dropped) {
      peer.arrive(now, bytes, told);
    }
    if let Some(command) = self.ends.get_mut(&number).and_then(|end| end.closing.take()) {
      self.close_now(number, command, told);
    }
  }

  fn retry(&mut self, now: u64, number: u64, told: &mut Notifications) {
    if let Some(bytes) = self.ends.get_mut(&number).and_then(|end| end.refused.take()) {
      self.pass(now, number, bytes, told);
    }
  }

  pub(super) fn run_due(&mut self, now: u64) -> Notifications {
    let mut told = Notifications::default();
    for end in self.ends.values_mut() {
      end.dequeue(now, &mut told);
    }
    let numbers: Vec<u64> = self.ends.keys().copied().collect();
    for number in numbers {
      self.retry(now, number, &mut told);
    }
    told
  }

  pub(super) fn next_due(&self) -> Option<u64> {
    self.ends.values().filter_map(Endpoint::next_due).min()
  }

  pub(super) fn resume_reading(&mut self, number: u64) -> Notifications {
    let mut told = Notifications::default();
    if let Some(end) = self.ends.get_mut(&number) {
      end.resume_reading(&mut told);
    }
    told
  }

  pub(super) fn poll_event(&mut self, number: u64) -> Option<ConnectionEvent> {
    self.ends.get_mut(&number).and_then(Endpoint::poll_event)
  }

  /// A write that the throttle has refused goes on first, unless the connection is reset
  /// (`TcpConnection.scala:125-148,315-344`).
  pub(super) fn close(&mut self, number: u64, command: ConnectionCloseCommand) -> Notifications {
    let mut told = Notifications::default();
    let writing = self.ends.get_mut(&number).filter(|end| end.refused.is_some());
    match writing.filter(|_| command != ConnectionCloseCommand::Abort) {
      | Some(end) => {
        end.closing.get_or_insert(command);
      },
      | None => self.close_now(number, command, &mut told),
    }
    told
  }

  fn close_now(&mut self, number: u64, command: ConnectionCloseCommand, told: &mut Notifications) {
    match command {
      | ConnectionCloseCommand::Abort => self.end(number, ConnectionEvent::Aborted, told),
      | ConnectionCloseCommand::Close => self.end(number, ConnectionEvent::Closed, told),
      | ConnectionCloseCommand::ConfirmedClose => self.end_output(number, told),
    }
  }

  /// Only a side that has read the end of the peer is done at once. Another one reads what has arrived
  /// first (`TcpConnection.scala:326-338`).
  fn end_output(&mut self, number: u64, told: &mut Notifications) {
    let Some(end) = self.ends.get_mut(&number).filter(|end| !end.finished && !end.output_closed) else { return };
    if end.peer_end_read {
      self.end(number, ConnectionEvent::ConfirmedClosed, told);
      return;
    }
    end.output_closed = true;
    let other = end.other;
    self.peer_closes(other, told);
  }

  /// Tells the end `number` that its peer has ended its output. A connection that waits for a command is over
  /// with that, and its node never sees it (`ThrottlerTransportAdapter.scala:473,570-571`).
  fn peer_closes(&mut self, number: u64, told: &mut Notifications) {
    let Some(end) = self.ends.get_mut(&number) else { return };
    if end.stage == Stage::WaitMode {
      self.end(number, ConnectionEvent::Closed, told);
    } else {
      end.peer_closes(told);
    }
  }

  /// Ends the connection for the end `number` with `event`, and tells the other end, which still reads what
  /// has arrived unless the connection is reset.
  fn end(&mut self, number: u64, event: ConnectionEvent, told: &mut Notifications) {
    let Some(end) = self.ends.get_mut(&number).filter(|end| !end.finished) else { return };
    let (other, is_reset) = (end.other, event == ConnectionEvent::Aborted);
    end.finish(event, told);
    if end.stage == Stage::WaitMode {
      // No stream has this end, so none can let it go.
      self.ends.remove(&number);
    }
    if !is_reset {
      self.peer_closes(other, told);
    } else if let Some(peer) = self.ends.get_mut(&other) {
      peer.finish(ConnectionEvent::ErrorClosed(RESET.to_owned()), told);
      if peer.stage == Stage::WaitMode {
        self.ends.remove(&other);
      }
    }
  }

  /// Ends all connections of `node` to `peer` (`ThrottlerTransportAdapter.scala:324-337`).
  pub(super) fn end_between(&mut self, node: &NodeKey, peer: &NodeKey, event: &ConnectionEvent) -> Notifications {
    let mut told = Notifications::default();
    for number in self.between(node, peer) {
      self.end(number, event.clone(), &mut told);
    }
    told
  }

  /// Forgets an end whose stream has dropped it. A connection that still goes on is reset.
  pub(super) fn forget(&mut self, number: u64) -> Notifications {
    let mut told = Notifications::default();
    self.end(number, ConnectionEvent::Aborted, &mut told);
    if let Some(observer) = self.ends.remove(&number).and_then(Endpoint::into_observer) {
      told.release(observer);
    }
    told
  }
}
