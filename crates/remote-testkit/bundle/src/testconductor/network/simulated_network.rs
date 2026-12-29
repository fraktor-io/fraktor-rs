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

use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_remote_port::{
  tcp::{ConnectionAcceptor, ConnectionEvent},
  RemoteClockPort,
};

use super::{NodeKey, SimulatedConnector, Switchboard};
use crate::testconductor::throttle_domain::{Direction, ThrottleMode};

pub(super) type WeakNetwork = (Weak<Mutex<Switchboard>>, Clock);

type Clock = Arc<dyn RemoteClockPort + Send + Sync>;

/// The network of all nodes of a multi-node test. A clone is the same network.
///
/// Connections and connectors do not keep it alive.
#[derive(Clone)]
pub struct SimulatedNetwork {
  board: Arc<Mutex<Switchboard>>,
  clock: Clock,
}

impl SimulatedNetwork {
  /// Creates a network without nodes that throttles by `clock`.
  ///
  /// Every bucket is empty at the time 0 (`Player.scala:269-273`), so a clock that has run for a while
  /// lets the first payload pass at once, as `System.nanoTime` does in Pekko.
  #[must_use]
  pub fn new(clock: Arc<dyn RemoteClockPort + Send + Sync>) -> Self {
    Self { board: Arc::default(), clock }
  }

  /// Returns what opens the connections of `node`.
  #[must_use]
  pub fn connector(&self, node: NodeKey) -> SimulatedConnector {
    SimulatedConnector::new(self.downgrade(), node)
  }

  /// Hands the connections to `node` to `acceptor` from now on, in place of an earlier one.
  pub fn listen(&self, node: NodeKey, acceptor: Box<dyn ConnectionAcceptor>) {
    let earlier = self.board().listeners.insert(node, Arc::from(acceptor));
    drop(earlier);
  }

  /// Refuses connections to `node` from now on.
  pub fn unlisten(&self, node: &NodeKey) {
    let earlier = self.board().listeners.remove(node);
    drop(earlier);
  }

  /// Makes `node` treat what it exchanges with `peer` in `direction` by `mode`, on its connections and
  /// on later ones (`ThrottlerTransportAdapter.scala:313-323`).
  pub fn set_throttle(&self, node: &NodeKey, peer: &NodeKey, direction: Direction, mode: ThrottleMode) {
    let now = self.now();
    let told = self.board().set_throttle(now, (node, peer), direction, mode);
    told.send(self);
  }

  /// Closes the connections of `node` to `peer`. The peer reads the end of the stream.
  pub fn disconnect(&self, node: &NodeKey, peer: &NodeKey) {
    let told = self.board().end_between(node, peer, &ConnectionEvent::Closed);
    told.send(self);
  }

  /// Resets the connections of `node` to `peer`. What has not been read is lost.
  pub fn abort(&self, node: &NodeKey, peer: &NodeKey) {
    let told = self.board().end_between(node, peer, &ConnectionEvent::Aborted);
    told.send(self);
  }

  /// Passes on what is due by now, and tries refused writes again.
  pub fn run_due(&self) {
    let now = self.now();
    let told = self.board().run_due(now);
    told.send(self);
  }

  /// Returns when the next payload that a node holds back is due, in nanoseconds of the clock. A write that
  /// waits for its throttle does not count.
  #[must_use]
  pub fn next_due_nanos(&self) -> Option<u64> {
    self.board().next_due()
  }

  /// The network does not keep the controller alive. A controller that has stopped accepts nobody.
  pub(in crate::testconductor) fn publish_controller(&self, node: NodeKey, controller: &ActorRef) {
    let earlier = self.board().controllers.insert(node, controller.downgrade());
    drop(earlier);
  }

  pub(in crate::testconductor) fn controller(&self, node: &NodeKey) -> Option<ActorRef> {
    let controller = self.board().controllers.get(node).cloned();
    controller.and_then(|controller| controller.upgrade()).filter(|controller| !controller.is_terminated())
  }

  pub(super) fn now(&self) -> u64 {
    self.clock.now_nanos()
  }

  pub(super) fn board(&self) -> MutexGuard<'_, Switchboard> {
    self.board.lock().unwrap_or_else(PoisonError::into_inner)
  }

  pub(super) fn downgrade(&self) -> WeakNetwork {
    (Arc::downgrade(&self.board), Arc::clone(&self.clock))
  }

  /// Returns the network of [`downgrade`](Self::downgrade) if it is still there.
  pub(super) fn upgrade((board, clock): &WeakNetwork) -> Option<Self> {
    Some(Self { board: board.upgrade()?, clock: Arc::clone(clock) })
  }
}
