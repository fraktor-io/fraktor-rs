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

//! A transport over TCP: its listener, its inbound streams, and the associations that it ends
//! (`ArteryTransport.scala:470-478`, `643-744`, `ArteryTcpTransport.scala:244-322`, `498-524`).

use alloc::{boxed::Box, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    scheduler::{Cancellable, FnSchedulerTask, Scheduler, TaskExecutor},
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  pattern::detached::DetachedFuture,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::outbound_stream::IdleAssociation;
use fraktor_remote_port::{
  tcp::{ConnectionAcceptor, RemoteTcpIncomingPort, RemoteTcpListenerPort},
  RemoteClockPort,
};
use fraktor_stream_kernel::kernel::{error::StreamError, sync::Weak};

use super::{ShutdownDeadline, TransportAssociation};
use crate::kernel::{
  artery::{
    artery_settings::ArterySettings,
    inbound::InboundStreams,
    outbound::{TransportKillSwitch, TransportShutdownError},
    tcp::ConnectionFlows,
  },
  flush::{FlushCompletion, FlushOnShutdown},
  sync::LockCell,
};

type Associations = Vec<Arc<dyn TransportAssociation>>;

/// A bound transport over TCP or TLS.
///
/// It runs the inbound streams, hands them every connection of the listener, and removes the associations that
/// nobody uses. Its shutdown first tells the peers, then ends the streams, and frees the address last. The drop of a
/// transport without a shutdown tells nobody, and ends the streams and the listener.
pub struct TcpTransport<M> {
  own: Weak<Self>,
  system: WeakActorSystem,
  scheduler: Arc<dyn Scheduler>,
  settings: ArterySettings,
  switch: TransportKillSwitch,
  inbound: Arc<InboundStreams<M>>,
  connections: ConnectionFlows,
  listener: Box<dyn RemoteTcpListenerPort>,
  /// Where the listener is bound.
  bound: (String, u16),
  executor: Arc<dyn TaskExecutor>,
  clock: Box<dyn RemoteClockPort + Send + Sync>,
  associations: LockCell<Associations>,
  removal: LockCell<Option<Arc<dyn Cancellable>>>,
}

/// Runs each connection into the streams (`Sink.foreach`, `ArteryTcpTransport.scala:272-275`).
struct Acceptor<M>(Weak<TcpTransport<M>>);

impl<M: Send + 'static> ConnectionAcceptor for Acceptor<M> {
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>) {
    let Some(transport) = self.0.upgrade() else { return };
    let (host, port) = &transport.bound;
    // A connection that does not start is closed, and the listener goes on.
    drop(transport.inbound.attach(transport.connections.inbound(connection, host, *port)));
  }
}

impl<M> TcpTransport<M> {
  fn cancel_removal(&self) {
    if let Some(removal) = self.removal.with(Option::take) {
      removal.cancel();
    }
  }
}

impl<M> Drop for TcpTransport<M> {
  /// Ends the transport without a flush, as Pekko does when its process ends without a shutdown
  /// (`ArteryTransport.scala:499-517`, `669-710`). Nobody waits for the streams, because a drop cannot.
  ///
  /// It also finishes a shutdown whose executor has given up the work. After a complete one it finds nothing left to
  /// do.
  fn drop(&mut self) {
    self.switch.end_at_once();
    self.inbound.shut_down();
    // The call gives the address up. The future only tells when.
    drop(self.listener.unbind());
    self.cancel_removal();
  }
}

impl<M: Send + 'static> TcpTransport<M> {
  /// The transport of `system` with `settings`, bound by `listener` to `bound`. It runs after [`start`](Self::start).
  ///
  /// The system has to live until the shutdown has ended. `switch` is the one of `inbound` and of the outbound streams of every association. `executor` runs the
  /// shutdown (`internalDispatcher`). `clock` is the one of the associations.
  #[must_use]
  pub fn new(
    system: &ActorSystem,
    (settings, switch): (ArterySettings, TransportKillSwitch),
    inbound: Arc<InboundStreams<M>>,
    connections: ConnectionFlows,
    (listener, bound): (Box<dyn RemoteTcpListenerPort>, (String, u16)),
    executor: Arc<dyn TaskExecutor>,
    clock: impl RemoteClockPort + Send + Sync + 'static,
  ) -> Arc<Self> {
    Arc::new_cyclic(|own| Self {
      own: Weak::clone(own),
      system: system.downgrade(),
      scheduler: system.scheduler(),
      settings,
      switch,
      inbound,
      connections,
      listener,
      bound,
      executor,
      clock: Box::new(clock),
      associations: LockCell::new(SpinLockFactory.new_lock(), Vec::new()),
      removal: LockCell::new(SpinLockFactory.new_lock(), None),
    })
  }

  /// Runs the inbound streams, takes connections, and starts to remove unused associations
  /// (`ArteryTransport.scala:426-478`).
  ///
  /// # Errors
  ///
  /// Returns what keeps a stream, the removal or the listener from starting. The address is free then, unless a
  /// shutdown has begun, which frees it.
  pub fn start(&self) -> Result<(), StreamError> {
    let started = self.inbound.run().and_then(|()| self.book_removal()).and_then(|()| {
      // It comes last, so that no connection has to go when something else fails.
      self.listener.listen(Box::new(Acceptor(Weak::clone(&self.own)))).map_err(StreamError::from_message)
    });
    started.inspect_err(|_| self.abandon_start())
  }

  /// Books the removal of unused associations (`startRemoveQuarantinedAssociationTask`).
  fn book_removal(&self) -> Result<(), StreamError> {
    let own = Weak::clone(&self.own);
    let task = FnSchedulerTask::new(move || {
      if let Some(transport) = own.upgrade().filter(|transport| !transport.switch.is_shutdown()) {
        transport.remove_unused();
      }
    });
    let after = self.settings.advanced().values().remove_quarantined_association_after;
    let task = self.scheduler.schedule_with_fixed_delay(after, after / 2, Arc::new(task), Arc::clone(&self.executor));
    let task = task.map_err(StreamError::from_error)?;
    if let Some(previous) = self.removal.with(|removal| removal.replace(task)) {
      previous.cancel();
    }
    Ok(())
  }

  /// Takes back what a failed start has begun. A shutdown ends the streams and the listener itself, because its flush
  /// still needs them.
  fn abandon_start(&self) {
    self.cancel_removal();
    if !self.switch.is_shutdown() {
      self.inbound.shut_down();
      // The call gives the address up, and nobody has to wait for a listener that has not listened.
      drop(self.listener.unbind());
    }
  }

  /// Adds an association, so that the shutdown flushes it and waits for it (`ArteryTransport.scala:575-583`).
  ///
  /// # Errors
  ///
  /// Returns [`TransportShutdownError`] after the shutdown has begun (`ShuttingDown`).
  pub fn add_association(&self, association: Arc<dyn TransportAssociation>) -> Result<(), TransportShutdownError> {
    // The shutdown sets the flag before it reads the list, so none is added behind it.
    let refused = self.associations.with(|associations| {
      if self.switch.is_shutdown() {
        return Some(association);
      }
      associations.push(association);
      None
    });
    refused.map_or(Ok(()), |_| Err(TransportShutdownError))
  }

  /// Shuts the transport down (`ArteryTransport.scala:643-710`). It goes on also when nobody waits for it, and all
  /// calls after the first one end at once.
  ///
  /// The peers get `shutdown-flush-timeout` to acknowledge that the system terminates, and the streams get
  /// `shutdown-streams-timeout` to end. Neither keeps the transport from freeing its address.
  pub fn shutdown(&self) -> DetachedFuture<()> {
    let transport = if self.switch.begin_shutdown() { self.own.upgrade() } else { None };
    let work = async move {
      if let Some(transport) = transport {
        transport.flush().await;
        transport.end().await;
      }
    };
    DetachedFuture::start(work, Arc::clone(&self.executor))
  }

  async fn flush(&self) {
    let associations = self.all_associations();
    let timeout = self.settings.advanced().values().shutdown_flush_timeout;
    let done = FlushCompletion::new();
    let flushed = associations.into_iter().map(|association| association as _).collect();
    // Without an association there is nothing to flush.
    let Ok(props) = FlushOnShutdown::props(done.clone(), timeout, flushed) else { return };
    let props = props.with_dispatcher(INTERNAL_DISPATCHER_ID);
    // The shutdown goes on after a failed flush, too.
    if self.system.system_actor_of(props, "remoteFlushOnShutdown").is_ok() {
      drop(done.await);
    }
  }

  /// `internalShutdown` (`ArteryTransport.scala:669-710`) and `shutdownTransport`
  /// (`ArteryTcpTransport.scala:498-505`).
  async fn end(&self) {
    self.switch.abort_streams();
    let timeout = self.settings.advanced().values().shutdown_streams_timeout;
    let deadline = ShutdownDeadline::after(timeout, &*self.scheduler, Arc::clone(&self.executor));
    deadline.limit(self.streams_completed()).await;
    self.inbound.shut_down();
    self.listener.unbind().await;
    self.cancel_removal();
  }

  /// `streamsCompleted` (`ArteryTransport.scala:735-744`).
  async fn streams_completed(&self) {
    for association in self.all_associations() {
      association.streams_completed().await;
    }
    self.inbound.streams_completed().await;
  }

  fn all_associations(&self) -> Associations {
    self.associations.with(|associations| associations.clone())
  }

  /// `removeUnusedQuarantined` (`Association.scala:1210-1262`).
  fn remove_unused(&self) {
    let unused = self.all_associations().into_iter().filter(|association| self.is_unused(&**association));
    for association in unused.collect::<Associations>() {
      // It may be in use again, for example while the streams of the ones before it stopped.
      if !self.is_unused(&*association) {
        continue;
      }
      let removed = self.associations.with(|associations| {
        let index = associations.iter().position(|other| Arc::ptr_eq(other, &association))?;
        Some(associations.swap_remove(index))
      });
      if let Some(association) = removed {
        association.removed_after_quarantined();
      }
    }
  }

  fn is_unused(&self, association: &dyn TransportAssociation) -> bool {
    let after = self.settings.advanced().values().remove_quarantined_association_after;
    let after = u64::try_from(after.as_nanos()).unwrap_or(u64::MAX);
    IdleAssociation::at(self.clock.now_nanos(), association.last_used_nanos(), association.uid_state())
      .is_removable(after)
  }
}
