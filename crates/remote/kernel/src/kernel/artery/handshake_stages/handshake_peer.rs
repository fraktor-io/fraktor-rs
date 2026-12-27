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

//! Shared peer identity and per-materialization listeners (Association.scala:289-330).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  vec::Vec,
};
use fraktor_actor_kernel::kernel::{message::Message, sync::SpinLockFactory};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::{
  artery_handshake_stage::registration_candidate,
  handshake::{HandshakeAcceptance, HandshakeKind},
};
use fraktor_stream_kernel::{async_time::SharedClock, kernel::stage::callback::AsyncCallback};

use super::HandshakeEvents;
use crate::kernel::{
  control::{HandshakeRsp, UniqueAddress},
  handshake::{AssociationState, HandshakeMessage},
  sync::{Arc, LockCell},
};

#[derive(Default)]
struct PeerState {
  association: AssociationState,
  // Keep replaced identities for this association's lifetime. They stay admitted but cannot take
  // the lane back. Replacement alone does not warrant sending a Quarantined notice.
  superseded: BTreeSet<u64>,
  harmless: BTreeSet<u64>,
  next: u64,
  listeners: BTreeMap<u64, AsyncCallback<u64>>,
}

/// Peer identity shared by all materializations for the same remote address.
/// Each outbound lane owns its own demand, pending element and timers. The timestamp of the last use
/// belongs to the association, so every lane reads and writes the same one.
#[derive(Clone)]
pub struct HandshakePeer {
  pub(super) local: UniqueAddress,
  pub(super) remote: Address,
  pub(super) events: Arc<dyn HandshakeEvents>,
  clock: SharedClock,
  state: Arc<LockCell<PeerState>>,
}

impl HandshakePeer {
  /// Starts with the association's current identity, including any retired incarnations. `clock` is the
  /// one that the timers of the lanes read.
  #[must_use]
  pub fn new(
    local: UniqueAddress,
    remote: Address,
    association: AssociationState,
    events: Arc<dyn HandshakeEvents>,
    clock: SharedClock,
  ) -> Self {
    association.touch_if_unused(clock.now_nanos().max(0) as u64);
    let state = PeerState { association, ..PeerState::default() };
    Self { local, remote, events, clock, state: Arc::new(LockCell::new(SpinLockFactory.new_lock(), state)) }
  }

  fn now_nanos(&self) -> u64 {
    self.clock.now_nanos().max(0) as u64
  }

  pub(super) fn listen(&self, callback: AsyncCallback<u64>) -> (u64, AssociationState) {
    self.state.with(|s| {
      let id = s.next;
      s.next = s.next.wrapping_add(1);
      s.listeners.insert(id, callback);
      (id, s.association.clone())
    })
  }

  pub(super) fn detach(&self, id: u64) {
    drop(self.state.with(|s| s.listeners.remove(&id)));
  }

  /// Whether `uid` has completed a handshake with this association. A replaced incarnation stays
  /// registered (Association.scala:1178-1205, Handshake.scala:330-335), so its messages in flight pass.
  /// Quarantine is a separate check, in [`Self::isolation`].
  pub(super) fn known(&self, uid: u64) -> bool {
    self.state.with(|s| {
      s.association.peer_uid() == Some(uid) || s.superseded.contains(&uid) || s.association.retired().contains(&uid)
    })
  }

  /// Recheck notifications that were already queued when a different lane
  /// completed a newer handshake.
  pub(super) fn is_current(&self, uid: u64) -> bool {
    self.state.with(|s| s.association.is_known_origin(uid))
  }

  pub(super) fn complete(&self, message: &HandshakeMessage, control: bool) {
    let (kind, from, target) = match message {
      | HandshakeMessage::Request(req) => (HandshakeKind::Request, req.from(), req.to() == self.local.address()),
      | HandshakeMessage::Response(rsp) => (HandshakeKind::Response, rsp.from(), true),
    };
    let peer = from.address() == &self.remote && from.address() != self.local.address();
    if !HandshakeAcceptance::completes(kind, control, target, peer) {
      return;
    }
    let now = self.now_nanos();
    let uid = from.uid();
    let listeners = self.state.with(|s| {
      // A response shows that the other system is alive, whichever incarnation sent it
      // (Handshake.scala:255-259).
      if HandshakeAcceptance::records_use(kind, control, peer) {
        s.association.touch(now);
      }
      let Some(candidate) =
        registration_candidate(uid, s.superseded.contains(&uid), s.association.retired().contains(&uid))
      else {
        return Vec::new();
      };
      if let Some(previous) = s.association.peer_uid().filter(|previous| *previous != candidate) {
        s.superseded.insert(previous);
        s.association.touch(now);
      }
      s.association.register(candidate);
      s.listeners.values().cloned().collect::<Vec<_>>()
    });
    for listener in listeners {
      listener.invoke(uid);
    }
    // A correctly addressed request still needs its control reply, even
    // when its origin no longer owns the lane (Handshake.scala:282-287).
    if matches!(kind, HandshakeKind::Request) {
      self.events.send_control(Message::new(HandshakeRsp::new(self.local.clone())));
    }
  }

  /// Retires the indicated incarnation only if it still owns this association.
  pub fn quarantine(&self, from: &UniqueAddress, harmless: bool) {
    if from.address() != &self.remote {
      return;
    }
    let now = self.now_nanos();
    let retired = self.state.with(|s| {
      if s.association.peer_uid() != Some(from.uid()) || s.association.retired().contains(&from.uid()) {
        return false;
      }
      s.association.retire_peer();
      // newQuarantined starts a new timestamp (ArteryTransport.scala:211-221).
      s.association.touch(now);
      if harmless {
        s.harmless.insert(from.uid());
      }
      true
    });
    if retired && harmless {
      self.events.harmless_quarantine(from);
    }
  }

  pub(super) fn isolation(&self, uid: u64) -> (bool, bool) {
    self.state.with(|s| (s.association.retired().contains(&uid), s.harmless.contains(&uid)))
  }
}
