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
use fraktor_stream_kernel::kernel::stage::callback::AsyncCallback;

use super::HandshakeEvents;
use crate::kernel::{
  control::{HandshakeRsp, UniqueAddress},
  handshake::{AssociationState, HandshakeMessage},
  sync::{Arc, LockCell},
};

#[derive(Default)]
struct PeerState {
  association: AssociationState,
  // Keep replaced identities for this association's lifetime. Replacement
  // alone does not warrant sending a Quarantined notice.
  superseded: BTreeSet<u64>,
  harmless: BTreeSet<u64>,
  next: u64,
  listeners: BTreeMap<u64, AsyncCallback<HandshakeMessage>>,
}

/// Peer identity shared by all materializations for the same remote address.
/// Each outbound lane owns its own demand, pending element and timers.
#[derive(Clone)]
pub struct HandshakePeer {
  pub(super) local: UniqueAddress,
  pub(super) remote: Address,
  pub(super) events: Arc<dyn HandshakeEvents>,
  state: Arc<LockCell<PeerState>>,
}

impl HandshakePeer {
  /// Starts with the association's current identity, including any retired incarnations.
  #[must_use]
  pub fn new(
    local: UniqueAddress,
    remote: Address,
    association: AssociationState,
    events: Arc<dyn HandshakeEvents>,
  ) -> Self {
    let state = PeerState { association, ..PeerState::default() };
    Self { local, remote, events, state: Arc::new(LockCell::new(SpinLockFactory.new_lock(), state)) }
  }

  pub(super) fn listen(&self, callback: AsyncCallback<HandshakeMessage>) -> (u64, AssociationState) {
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

  pub(super) fn known(&self, uid: u64) -> bool {
    self.state.with(|s| s.association.peer_uid() == Some(uid) || s.association.retired().contains(&uid))
  }

  /// Recheck notifications that were already queued when a different lane
  /// completed a newer handshake.
  pub(super) fn is_current(&self, message: &HandshakeMessage) -> bool {
    let uid = match message {
      | HandshakeMessage::Request(request) => request.from().uid(),
      | HandshakeMessage::Response(response) => response.from().uid(),
    };
    self.state.with(|s| s.association.is_known_origin(uid))
  }

  pub(super) fn complete(&self, message: HandshakeMessage, control: bool) {
    let (kind, from, target) = match &message {
      | HandshakeMessage::Request(req) => (HandshakeKind::Request, req.from(), req.to() == self.local.address()),
      | HandshakeMessage::Response(rsp) => (HandshakeKind::Response, rsp.from(), true),
    };
    let peer = from.address() == &self.remote && from.address() != self.local.address();
    if !HandshakeAcceptance::completes(kind, control, target, peer) {
      return;
    }
    let listeners = self.state.with(|s| {
      let uid = from.uid();
      let Some(candidate) =
        registration_candidate(uid, s.superseded.contains(&uid), s.association.retired().contains(&uid))
      else {
        return Vec::new();
      };
      if let Some(previous) = s.association.peer_uid().filter(|previous| *previous != candidate) {
        s.superseded.insert(previous);
      }
      s.association.register(candidate);
      s.listeners.values().cloned().collect::<Vec<_>>()
    });
    for listener in listeners {
      listener.invoke(message.clone());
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
    let retired = self.state.with(|s| {
      if s.association.peer_uid() != Some(from.uid()) || s.association.retired().contains(&from.uid()) {
        return false;
      }
      s.association.retire_peer();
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
