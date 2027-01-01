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

//! Sans-IO `AssociationRegistry` coordinating remote associations, UID ownership,
//! handshake admission, UID-collision `Quarantined` notices, retries, timeouts,
//! and inbound delivery checks (`ArteryTransport.scala:107-221,775-800`,
//! `Association.scala:289-330,1178-1264`).

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec::Vec};
use core::{mem::take, time::Duration};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::{
  association_state::{InboundDeliveryDecision, UidRegistrationDecision},
  handshake::{HandshakeAcceptance, HandshakeKind, HandshakePhase},
};

use super::{
  remote_association::duration_nanos, HandshakeCompletion, HandshakeInboundOutcome, OutboundDispatch,
  RemoteAssociation, RoutedSend, RoutedSendOutcome, TickOutcome,
};
use crate::kernel::{
  artery::artery_settings::ArterySettings,
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::HandshakeSettings,
  large_message::LargeMessageError,
  quarantine::Quarantined,
  system_message::delivery::SendRefusal,
};

type EndpointKey = (String, String, u16);

/// Registry of remote associations keyed by address, canonical endpoint, monotonic association ID,
/// and peer UID.
#[derive(Debug)]
pub struct AssociationRegistry<M> {
  local: UniqueAddress,
  settings: HandshakeSettings,
  artery_settings: Option<ArterySettings>,
  next_id: u32,
  associations: DropOneByOne<BTreeMap<u32, RemoteAssociation<M>>>,
  address_to_id: BTreeMap<Address, u32>,
  endpoint_ids: BTreeMap<EndpointKey, Vec<u32>>,
  uid_owners: BTreeMap<u64, u32>,
}

impl<M> AssociationRegistry<M> {
  /// Creates an empty registry for `local` with outbound handshake `settings`.
  ///
  /// Without explicit [`ArterySettings`] (see [`Self::with_artery_settings`]), inbound handshake
  /// admission accepts only `local.address().protocol()`.
  #[must_use]
  pub const fn new(local: UniqueAddress, settings: HandshakeSettings) -> Self {
    Self {
      local,
      settings,
      artery_settings: None,
      next_id: 1,
      associations: DropOneByOne(BTreeMap::new()),
      address_to_id: BTreeMap::new(),
      endpoint_ids: BTreeMap::new(),
      uid_owners: BTreeMap::new(),
    }
  }

  /// Configures inbound handshake protocol admission from validated [`ArterySettings`].
  #[must_use]
  pub fn with_artery_settings(mut self, artery_settings: &ArterySettings) -> Self {
    self.artery_settings = Some(artery_settings.clone());
    self
  }

  fn accepts_protocol(&self, protocol: &str) -> bool {
    match &self.artery_settings {
      | Some(artery) => artery.accepts_protocol(protocol),
      | None => self.local.address().protocol() == protocol,
    }
  }

  fn matches_local_endpoint(&self, address: &Address) -> bool {
    address.system() == self.local.address().system()
      && address.host() == self.local.address().host()
      && address.port() == self.local.address().port()
  }

  fn is_known_actor_protocol(protocol: &str) -> bool {
    matches!(protocol, "fraktor" | "pekko")
  }

  fn endpoint_key(address: &Address) -> Option<EndpointKey> {
    if !Self::is_known_actor_protocol(address.protocol()) {
      return None;
    }
    let host = address.host()?;
    let port = address.port()?;
    Some((String::from(address.system()), String::from(host), port))
  }

  fn is_active_association(assoc: &RemoteAssociation<M>) -> bool {
    assoc.phase().is_running() || assoc.peer_uid().is_some()
  }

  fn active_endpoint_association(&self, address: &Address) -> Option<u32> {
    let key = Self::endpoint_key(address)?;
    let ids = self.endpoint_ids.get(&key)?;
    let mut fallback = None;
    for &id in ids {
      let Some(assoc) = self.associations.get(&id) else {
        continue;
      };
      if !Self::is_active_association(assoc) {
        continue;
      }
      if assoc.phase() == HandshakePhase::Waiting {
        return Some(id);
      }
      if fallback.is_none() {
        fallback = Some(id);
      }
    }
    fallback
  }

  fn resolve_inbound_association(&mut self, address: &Address, now_nanos: u64) -> (u32, bool) {
    if let Some(&id) = self.address_to_id.get(address) {
      if self.associations.get(&id).is_some_and(Self::is_active_association) {
        return (id, false);
      }
      if let Some(ep_id) = self.active_endpoint_association(address) {
        return (ep_id, false);
      }
      return (id, false);
    }
    if let Some(id) = self.active_endpoint_association(address) {
      return (id, false);
    }
    (self.ensure_association(address.clone(), now_nanos), true)
  }

  fn resolve_outbound_association(&mut self, remote: Address, now_nanos: u64) -> u32 {
    if let Some(&id) = self.address_to_id.get(&remote) {
      if self.associations.get(&id).is_some_and(Self::is_active_association) {
        return id;
      }
      if let Some(ep_id) = self.active_endpoint_association(&remote) {
        self.address_to_id.insert(remote, ep_id);
        return ep_id;
      }
      return id;
    }
    if let Some(id) = self.active_endpoint_association(&remote) {
      self.address_to_id.insert(remote, id);
      return id;
    }
    self.ensure_association(remote, now_nanos)
  }

  fn index_endpoint(&mut self, address: &Address, id: u32) {
    if let Some(key) = Self::endpoint_key(address) {
      let ids = self.endpoint_ids.entry(key).or_default();
      if !ids.contains(&id) {
        ids.push(id);
      }
    }
  }

  /// Ensures a [`RemoteAssociation`] exists for `remote`, returning its monotonic ID (`>= 1`).
  pub fn ensure_association(&mut self, remote: Address, now_nanos: u64) -> u32 {
    if let Some(&id) = self.address_to_id.get(&remote) {
      return id;
    }
    let id = self.next_id;
    self.next_id = self.next_id.saturating_add(1);
    self.address_to_id.insert(remote.clone(), id);
    self.associations.insert(id, RemoteAssociation::new(id, remote.clone(), now_nanos));
    self.index_endpoint(&remote, id);
    id
  }

  /// Looks up a remote association by its monotonic ID.
  #[must_use]
  pub fn association(&self, association_id: u32) -> Option<&RemoteAssociation<M>> {
    self.associations.get(&association_id)
  }

  /// Mutably looks up a remote association by its monotonic ID.
  pub fn association_mut(&mut self, association_id: u32) -> Option<&mut RemoteAssociation<M>> {
    self.associations.get_mut(&association_id)
  }

  /// Looks up a remote association by its canonical address.
  #[must_use]
  pub fn association_by_address(&self, remote: &Address) -> Option<&RemoteAssociation<M>> {
    let id = self.address_to_id.get(remote)?;
    self.associations.get(id)
  }

  /// Looks up the remote association whose peer has or had `uid` (`associationsByUid`,
  /// `Association.scala:1178-1179`).
  #[must_use]
  pub fn association_by_uid(&self, uid: u64) -> Option<&RemoteAssociation<M>> {
    let id = self.uid_owners.get(&uid)?;
    self.associations.get(id)
  }

  /// Completes a handshake for `association_id` and `uid`, delegating UID ownership and
  /// incarnation transitions to `fraktor-remote-domain::association_state`.
  ///
  /// Passing `association_id == 0` models the local system address (`RejectedSelfAddress`).
  pub fn complete_handshake_by_id(
    &mut self,
    association_id: u32,
    uid: u64,
    now_nanos: u64,
  ) -> (HandshakeCompletion, Vec<M>) {
    let existing_owner = self.uid_owners.get(&uid).copied();
    let registration = UidRegistrationDecision::evaluate(association_id == 0, association_id, existing_owner);
    if registration.permits_completion() {
      if let Some(assoc) = self.associations.get_mut(&association_id) {
        if matches!(registration, UidRegistrationDecision::Registered) {
          self.uid_owners.insert(uid, association_id);
        }
        let (transition, flushed) = assoc.apply_handshake_uid(uid, now_nanos);
        return (HandshakeCompletion::new(registration, Some(transition)), flushed);
      }
    }
    (HandshakeCompletion::new(registration, None), Vec::new())
  }

  /// Completes a handshake for `peer`, emitting a [`Quarantined`] control notice on UID collision
  /// (`ArteryTransport.scala:784-800`) without transferring ownership from the existing association.
  pub fn complete_handshake(
    &mut self,
    peer: &UniqueAddress,
    now_nanos: u64,
  ) -> (HandshakeCompletion, Vec<M>, Option<Quarantined>) {
    if self.matches_local_endpoint(peer.address()) {
      let (completion, _) = self.complete_handshake_by_id(0, peer.uid(), now_nanos);
      return (completion, Vec::new(), None);
    }
    let (assoc_id, created) = self.resolve_inbound_association(peer.address(), now_nanos);
    let (completion, flushed) = self.complete_handshake_by_id(assoc_id, peer.uid(), now_nanos);
    if completion.registration().permits_completion() {
      if !created {
        self.address_to_id.insert(peer.address().clone(), assoc_id);
      }
      self.index_endpoint(peer.address(), assoc_id);
      (completion, flushed, None)
    } else {
      let notice =
        completion.registration().sends_quarantined().then(|| Quarantined::new(self.local.clone(), peer.clone()));
      (completion, Vec::new(), notice)
    }
  }

  /// Admits an inbound `HandshakeReq`, verifying target address, accepted protocol names,
  /// UID ownership, and returning a `HandshakeRsp` plus any flushed outbound messages on success,
  /// or a `Quarantined` control notice on UID collision (`ArteryTransport.scala:784-800`).
  pub fn receive_handshake_req(&mut self, req: &HandshakeReq, now_nanos: u64) -> HandshakeInboundOutcome<M> {
    let targets_local = self.matches_local_endpoint(req.to()) && self.accepts_protocol(req.to().protocol());
    let from_addr = req.from().address();
    let from_protocol_accepted = self.accepts_protocol(from_addr.protocol());
    if !targets_local || !from_protocol_accepted {
      return HandshakeInboundOutcome::DeniedUnknownLocalAddress;
    }
    let from_peer = !self.matches_local_endpoint(from_addr);
    if !HandshakeAcceptance::completes(HandshakeKind::Request, true, targets_local, from_peer) {
      let (completion, _) = self.complete_handshake_by_id(0, req.from().uid(), now_nanos);
      return HandshakeInboundOutcome::Rejected { completion, quarantined_notice: None };
    }
    let (completion, flushed, quarantined_notice) = self.complete_handshake(req.from(), now_nanos);
    if completion.registration().permits_completion() {
      HandshakeInboundOutcome::AcceptedRequest {
        completion,
        reply: HandshakeRsp::new(self.local.clone()),
        flushed: DropOneByOne(flushed),
      }
    } else {
      HandshakeInboundOutcome::Rejected { completion, quarantined_notice }
    }
  }

  /// Admits an inbound `HandshakeRsp`, correlating canonical protocol responses with any pending
  /// association for the same remote endpoint, flushing buffered outbound messages on success,
  /// and emitting a `Quarantined` control notice on UID collision (`ArteryTransport.scala:784-800`).
  pub fn receive_handshake_rsp(&mut self, rsp: &HandshakeRsp, now_nanos: u64) -> HandshakeInboundOutcome<M> {
    let rsp_addr = rsp.from().address();
    let from_local = rsp_addr == self.local.address()
      || (self.matches_local_endpoint(rsp_addr) && self.accepts_protocol(rsp_addr.protocol()));
    if from_local {
      let (completion, _) = self.complete_handshake_by_id(0, rsp.from().uid(), now_nanos);
      return HandshakeInboundOutcome::Rejected { completion, quarantined_notice: None };
    }
    if !self.accepts_protocol(rsp_addr.protocol()) {
      return HandshakeInboundOutcome::DeniedUnknownLocalAddress;
    }
    // The response shows that the other system is alive, before its UID is looked at (`Handshake.scala:255-259`).
    let (association_id, _) = self.resolve_inbound_association(rsp_addr, now_nanos);
    if let Some(association) = self.associations.get_mut(&association_id) {
      association.touch(now_nanos);
    }
    let (completion, flushed, quarantined_notice) = self.complete_handshake(rsp.from(), now_nanos);
    if completion.registration().permits_completion() {
      HandshakeInboundOutcome::AcceptedResponse { completion, flushed: DropOneByOne(flushed) }
    } else {
      HandshakeInboundOutcome::Rejected { completion, quarantined_notice }
    }
  }

  /// Quarantines `uid` (optionally harmless) on `association_id`. As in Pekko, this has an effect only when
  /// `uid` is the current one of the peer: an earlier UID stays admitted unless it was quarantined before it
  /// was replaced (`Association.scala:554-620`).
  pub fn quarantine_uid(&mut self, association_id: u32, uid: u64, harmless: bool, now_nanos: u64) {
    if let Some(assoc) = self.associations.get_mut(&association_id) {
      assoc.quarantine_uid(uid, harmless, now_nanos);
    }
  }

  /// Removes every association that was not used for `after` and whose current UID is quarantined or unknown,
  /// and returns the removed ones (`removeUnusedQuarantined`, `Association.scala:1210-1264`).
  ///
  /// All UIDs of a removed association go with it, the earlier ones too. Their messages are then of an unknown
  /// origin, and each UID may be registered anew, also for another address. The caller sends the messages that
  /// still wait in a returned association to the dead letters.
  pub fn remove_unused_quarantined(&mut self, now_nanos: u64, after: Duration) -> Vec<RemoteAssociation<M>> {
    let after_nanos = duration_nanos(after);
    let (removed, kept) = take(&mut self.associations)
      .into_iter()
      .partition::<BTreeMap<_, _>, _>(|(_, association)| association.is_unused(now_nanos, after_nanos));
    self.associations = DropOneByOne(kept);
    self.address_to_id.retain(|_, id| !removed.contains_key(id));
    self.uid_owners.retain(|_, id| !removed.contains_key(id));
    self.endpoint_ids.retain(|_, ids| {
      ids.retain(|id| !removed.contains_key(id));
      !ids.is_empty()
    });
    removed.into_values().collect()
  }

  /// Evaluates whether an inbound message from `origin_uid`, other than one of the handshake, may be
  /// delivered, delegating to [`InboundDeliveryDecision::evaluate`]. The association is looked up by the UID
  /// alone, whichever connection carried the message (`Codecs.scala:428`). An earlier UID of the peer counts
  /// as well (`Handshake.scala:330-335`).
  #[must_use]
  pub fn evaluate_inbound(&self, origin_uid: u64) -> InboundDeliveryDecision {
    let owner = self.association_by_uid(origin_uid);
    InboundDeliveryDecision::evaluate(owner.map(|association| association.quarantine_status(origin_uid)))
  }

  /// Offers an outbound user message to `remote`, starting or lazily restarting the outbound
  /// handshake if required and dropping ordinary messages when the active peer UID is quarantined.
  pub fn send(&mut self, remote: Address, message: M, now_nanos: u64) -> OutboundDispatch<M> {
    let assoc_id = self.resolve_outbound_association(remote, now_nanos);
    let local = &self.local;
    let settings = self.settings;
    match self.associations.get_mut(&assoc_id) {
      | Some(assoc) => assoc.enqueue_outbound(local, settings, message, now_nanos),
      | None => OutboundDispatch::new(assoc_id, None, Vec::new()),
    }
  }

  /// Routes the outbound message `send` to `remote` through the unified [`RemoteAssociation`]
  /// (enforcing quarantine gating/piercing,
  /// [`SystemMessageDelivery`](crate::kernel::system_message::delivery::SystemMessageDelivery) for
  /// system messages,
  /// [`OutboundControlJunction`](crate::kernel::control_junction::OutboundControlJunction) for
  /// control messages, and multi-lane routing/budgets).
  ///
  /// # Errors
  ///
  /// Returns [`LargeMessageError::FrameExceedsBudget`] when `payload_len` exceeds the target
  /// stream's frame budget.
  pub fn send_routed(
    &mut self,
    remote: Address,
    send: RoutedSend<'_, M>,
    now_nanos: u64,
  ) -> Result<RoutedSendOutcome<M>, Box<LargeMessageError>> {
    let assoc_id = self.resolve_outbound_association(remote, now_nanos);
    match self.associations.get_mut(&assoc_id) {
      | Some(assoc) => assoc.send_routed(send),
      | None => Ok(RoutedSendOutcome::Refused { reason: SendRefusal::Ended, message: send.message }),
    }
  }

  /// Advances virtual time to `now_nanos`, emitting retry `HandshakeReq`s and draining
  /// timed-out outbound queues to dead letters.
  pub fn on_tick(&mut self, now_nanos: u64) -> TickOutcome<M> {
    let mut retry_requests = Vec::new();
    let mut dead_letters = Vec::new();
    let mut timed_out = Vec::new();
    let local = &self.local;
    let settings = self.settings;
    for assoc in self.associations.values_mut() {
      let (retry, dropped, did_timeout) = assoc.on_tick(local, settings, now_nanos);
      if let Some(req) = retry {
        retry_requests.push(req);
      }
      if did_timeout {
        let addr = assoc.remote().clone();
        for msg in dropped {
          dead_letters.push((addr.clone(), msg));
        }
        timed_out.push(addr);
      }
    }
    TickOutcome::new(retry_requests, dead_letters, timed_out)
  }
}
