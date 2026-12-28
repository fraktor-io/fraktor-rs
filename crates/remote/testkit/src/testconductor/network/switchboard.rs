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

use super::{Endpoint, NodeKey, Notifications};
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
  /// Connects two nodes, and returns the numbers of both ends
  /// (`ThrottlerTransportAdapter.scala:305-311,339-342`).
  pub(super) fn connect(
    &mut self,
    now: u64,
    (from, client): (NodeKey, Arc<dyn RemoteTcpObserver>),
    (to, server): (NodeKey, Arc<dyn RemoteTcpObserver>),
  ) -> (u64, u64) {
    let (near, far) = (self.last_number + 1, self.last_number + 2);
    self.last_number = far;
    let ends =
      [(near, Endpoint::new(from.clone(), to.clone(), far, client)), (far, Endpoint::new(to, from, near, server))];
    for (number, mut end) in ends {
      if let Some((mode, direction)) = self.rules.get(&(end.node.clone(), end.peer.clone())) {
        // Nothing waits at a new end, so it has nothing to tell.
        end.rule(now, *mode, *direction, &mut Notifications::default());
      }
      self.ends.insert(number, end);
    }
    (near, far)
  }

  /// Ends a connection of `from` that `to` does not get, as it drops what it receives from `from`. Returns
  /// the number of the one end, which reads that the peer has closed
  /// (`ThrottlerTransportAdapter.scala:339-342,499-515`).
  pub(super) fn turn_away(
    &mut self,
    (from, client): (&NodeKey, &Arc<dyn RemoteTcpObserver>),
    to: &NodeKey,
  ) -> Option<u64> {
    let (mode, direction) = self.rules.get(&(to.clone(), from.clone()))?;
    if *mode != ThrottleMode::Blackhole || !direction.includes(Direction::Receive) {
      return None;
    }
    // Nobody has the number of the other end.
    let (near, far) = (self.last_number + 1, self.last_number + 2);
    self.last_number = far;
    let mut end = Endpoint::new(from.clone(), to.clone(), far, Arc::clone(client));
    // No read waits at a new end, so it has nothing to tell.
    end.peer_closes(&mut Notifications::default());
    self.ends.insert(near, end);
    Some(near)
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
      if let Some(end) = self.ends.get_mut(&number) {
        end.rule(now, mode, direction, &mut told);
      }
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
    if let Some(peer) = self.ends.get_mut(&other) {
      peer.peer_closes(told);
    }
  }

  /// Ends the connection for the end `number` with `event`, and tells the other end, which still reads what
  /// has arrived unless the connection is reset.
  fn end(&mut self, number: u64, event: ConnectionEvent, told: &mut Notifications) {
    let Some(end) = self.ends.get_mut(&number).filter(|end| !end.finished) else { return };
    let (other, is_reset) = (end.other, event == ConnectionEvent::Aborted);
    end.finish(event, told);
    let Some(peer) = self.ends.get_mut(&other) else { return };
    if is_reset {
      peer.finish(ConnectionEvent::ErrorClosed(RESET.to_owned()), told);
    } else {
      peer.peer_closes(told);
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
    if let Some(end) = self.ends.remove(&number) {
      told.release(end.into_observer());
    }
    told
  }
}
