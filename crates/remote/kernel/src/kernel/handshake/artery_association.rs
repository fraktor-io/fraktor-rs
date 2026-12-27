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

//! One association with its outbound control lane (`Handshake.scala:81-335`,
//! `Association.scala:289-328`).

use alloc::{
  collections::{BTreeMap, VecDeque},
  vec::Vec,
};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::handshake::{
  CallbackAction, HandshakeAcceptance, HandshakeKind, HandshakePhase, InputDisposition,
};
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};

use super::{
  AssociationState, HandshakeMessage, HandshakeOutlet, HandshakeReply, HandshakeSettings, OutboundItem, RefusedOrigin,
};
use crate::kernel::{
  artery::artery_settings::{CompressionValues, InvalidArterySetting},
  compression::{AssociationCompression, CompressionMessage, CompressionSettings, PendingLookups, TableKind},
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  serialization::CompressionLimits,
  timer::{RemoteTimerSignal, SchedulerRemoteTimer},
};

/// The sans-IO association between the local system and one remote address.
///
/// It runs the `OutboundHandshake` stage of the outbound lane and the `InboundHandshake`
/// admission of the association. The inbound side registers the peer and answers requests
/// whatever the state of the lane, as the two stages are separate (`Handshake.scala:232-287`).
/// A completion is published to a running lane later, as the `uniqueRemoteAddress` listener runs
/// through an async callback (`Handshake.scala:82-88`); while that callback runs, the lane does
/// not push. A lane that stopped removed its listener (`Handshake.scala:106-108`).
///
/// The advertisement timers of the inbound compression belong to the inbound streams, as in Pekko, where the
/// `Decoder` stage schedules them and its end cancels them (`Codecs.scala:407-419,578-603`). That stage
/// serves all inbound connections (`ArteryTcpTransport.scala:410-431`), so neither the end of the lane nor
/// the end of one connection stops them. Their owner calls [`Self::stop_inbound`]. The hit sampling of that
/// stage counts the messages of all peers, so it is no part of an association
/// ([`InboundSampling`](crate::kernel::compression::InboundSampling)).
///
/// The inbound compression tables belong to one UID each, and the earlier UIDs of the peer may have some, too:
/// a message of theirs creates them on demand, as in Pekko (`InboundCompressions.scala:122-145`). The tables of
/// the current UID are closed when another UID replaces it or it is quarantined
/// (`Association.scala:313-322,585-586`).
///
/// Each enabled table kind remembers every origin that looked up a compressed identifier
/// before its handshake. A matching handshake activates the counter. The next timer tick
/// for that kind expires any origins still waiting for a handshake.
pub struct ArteryAssociation<M, O, T, C> {
  local: UniqueAddress,
  remote: Address,
  settings: HandshakeSettings,
  compression_settings: CompressionSettings,
  state: AssociationState,
  compression: Option<AssociationCompression>,
  /// The inbound tables that messages of the earlier UIDs opened. Nothing is installed in their outbound half.
  earlier_compression: BTreeMap<u64, AssociationCompression>,
  pending_lookups: PendingLookups,
  pending_advertisements: VecDeque<CompressionMessage>,
  inbound_running: bool,
  phase: HandshakePhase,
  demand: bool,
  offered: Option<M>,
  pending: Option<M>,
  input_after_probe: bool,
  injection_due: bool,
  deferred: Option<HandshakeMessage>,
  in_callback: bool,
  deferred_deadline: bool,
  outlet: O,
  timers: T,
  clock: C,
}

impl<M, O, T, C> ArteryAssociation<M, O, T, C>
where
  O: HandshakeOutlet<M>,
  T: RemoteTimerPort,
  C: RemoteClockPort,
{
  /// Starts the lane and the inbound side of an association with `state` (`preStart`): the handshake
  /// deadline, the liveness probe, and any enabled compression advertisement timers are armed.
  ///
  /// # Panics
  ///
  /// Panics if the default compression table sizes are rejected, which no argument can cause.
  #[must_use]
  pub fn new(
    local: UniqueAddress,
    remote: Address,
    settings: HandshakeSettings,
    state: AssociationState,
    outlet: O,
    timers: T,
    clock: C,
  ) -> Self {
    Self::with_compression_settings(local, remote, settings, CompressionValues::default(), state, outlet, timers, clock)
      .expect("the default table sizes are supported")
  }

  /// Starts the lane of an association with explicit compression `compression_settings`
  /// (`ArterySettings.scala:304-341`, `Codecs.scala:407-418`).
  ///
  /// # Errors
  ///
  /// [`InvalidArterySetting`] when a table size is neither `0` nor a power of two, or has entries
  /// that a 16-bit table id cannot name (`TopHeavyHitters.scala:37-40`,
  /// `EnvelopeBufferPool.scala:97`).
  #[expect(clippy::too_many_arguments, reason = "mirrors ArteryAssociation::new with explicit compression settings")]
  pub fn with_compression_settings(
    local: UniqueAddress,
    remote: Address,
    settings: HandshakeSettings,
    compression_settings: CompressionValues,
    state: AssociationState,
    outlet: O,
    timers: T,
    clock: C,
  ) -> Result<Self, InvalidArterySetting> {
    let compression_settings = CompressionSettings::new(compression_settings)?;
    let compression = state.peer_uid().map(|uid| AssociationCompression::new(uid, compression_settings));
    let mut association = Self {
      local,
      remote,
      settings,
      compression_settings,
      state,
      compression,
      earlier_compression: BTreeMap::new(),
      pending_lookups: PendingLookups::default(),
      pending_advertisements: VecDeque::new(),
      inbound_running: true,
      phase: HandshakePhase::Start,
      demand: false,
      offered: None,
      pending: None,
      input_after_probe: false,
      injection_due: false,
      deferred: None,
      in_callback: false,
      deferred_deadline: false,
      outlet,
      timers,
      clock,
    };
    association.schedule_inbound_timers();
    // Another lane may already use the association; `preStart` does not count as a use.
    association.state.touch_if_unused(association.clock.now_nanos());
    association.start_lane();
    Ok(association)
  }

  /// Downstream pulls. The first pull always sends a `HandshakeReq`: a known peer completes the
  /// lane at once, an unknown one makes it wait and retry. A pull during the completion callback
  /// is deferred.
  pub fn pull(&mut self) {
    if !self.phase.is_running() {
      return;
    }
    self.demand = true;
    self.input_after_probe = false;
    if self.in_callback {
      return;
    }
    if let Some(next) = self.phase.on_first_pull(self.state.peer_uid().is_some()) {
      self.phase = next;
      if next == HandshakePhase::Completed {
        self.cancel_handshake_timers();
      } else {
        self.timers.schedule_with_fixed_delay(TimerKey::HandshakeRetry, self.settings.retry_interval);
      }
      self.push_handshake_req();
    }
  }

  /// Upstream offers a user message; it is handed back while another one waits.
  ///
  /// # Errors
  ///
  /// The message itself when the lane already holds an offered message.
  pub fn offer(&mut self, message: M) -> Result<(), M> {
    if self.offered.is_some() || !self.phase.is_running() {
      return Err(message);
    }
    self.offered = Some(message);
    Ok(())
  }

  /// Pushes the next user message downstream once the handshake completed (`onPush`, `onPull`).
  /// A due injection goes first when the outlet has demand. If a liveness probe used that
  /// demand while the inlet was pulled, the arriving message waits for the next pull.
  pub fn push_next(&mut self) {
    let inject = self.pending.is_none() && self.injection_due;
    let Some(disposition) = self.phase.input_disposition(self.in_callback, self.demand, self.input_after_probe, inject)
    else {
      return;
    };
    let Some(message) = self.pending.take().or_else(|| self.offered.take()) else {
      return;
    };
    self.input_after_probe = false;
    if inject {
      self.push_handshake_req();
    }
    match disposition {
      | InputDisposition::Deliver => self.push_user(message),
      | InputDisposition::Retain => self.pending = Some(message),
    }
  }

  /// A timer of the lane or of the inbound side fired. Each side takes its own timers only while it
  /// runs, and the completion callback of the lane holds up only the timers of the lane.
  pub fn on_timer(&mut self, key: TimerKey) {
    match key {
      | TimerKey::AdvertiseActorRefs => self.on_advertisement_timer(TableKind::ActorRef),
      | TimerKey::AdvertiseManifests => self.on_advertisement_timer(TableKind::Manifest),
      | _ if !self.phase.is_running() => {},
      // Handshake.scala:206-210 only marks the next message, in any phase; it sends nothing, so a
      // tick during the completion callback is kept as Pekko delivers it after that event.
      | TimerKey::InjectHandshake => self.injection_due = true,
      | TimerKey::HandshakeTimeout if self.in_callback => {
        // A first pull already received will complete this known peer and cancel its deadline.
        self.deferred_deadline = self.phase.callback_deadline(self.demand, self.deferred_deadline);
      },
      | _ if self.in_callback => {},
      | TimerKey::HandshakeRetry => {
        if self.phase.retry_armed() && self.demand {
          self.push_handshake_req();
        }
      },
      | TimerKey::LivenessProbe => self.probe_liveness(),
      | TimerKey::HandshakeTimeout => {
        if let Some(next) = self.phase.on_deadline() {
          self.shut_down(next);
        }
      },
      | TimerKey::AdvertisementResend | TimerKey::SamplingTick => {},
    }
  }

  /// An advertisement timer of the decoder fired (`Codecs.scala:597-603`).
  fn on_advertisement_timer(&mut self, kind: TableKind) {
    if !self.inbound_running {
      return;
    }
    let advertisements = self.advertise_used(kind);
    self.pending_advertisements.extend(advertisements);
  }

  /// An inbound stream received a handshake message (`InboundHandshake.onPush`). An admitted one
  /// completes the association later, in [`Self::complete_handshake`]; returns whether it was
  /// admitted. A control-stream response from the peer's address records use before any UID check.
  /// Neither the state of the outbound lane nor its completion callback matters: the inbound stage
  /// is separate (`Handshake.scala:232-287`).
  ///
  /// # Panics
  ///
  /// When an admitted handshake has not been completed yet: `InboundHandshake` pulls the next
  /// element only after `completeHandshake` (`Handshake.scala:283-289,304-312`), so a caller that
  /// receives again first breaks that order.
  pub fn receive_handshake(&mut self, message: HandshakeMessage, control_stream: bool) -> bool {
    assert!(self.deferred.is_none(), "the admitted handshake is completed before the next one is received");
    let (kind, from, targets_local) = match &message {
      | HandshakeMessage::Request(request) => {
        (HandshakeKind::Request, request.from(), request.to() == self.local.address())
      },
      | HandshakeMessage::Response(response) => (HandshakeKind::Response, response.from(), true),
    };
    let from_peer = from.address() == &self.remote && from.address() != self.local.address();
    if HandshakeAcceptance::records_use(kind, control_stream, from_peer) {
      self.state.touch(self.clock.now_nanos());
    }
    let admitted = HandshakeAcceptance::completes(kind, control_stream, targets_local, from_peer);
    if admitted {
      self.deferred = Some(message);
    }
    admitted
  }

  /// Completes the admitted handshake (`completeHandshake`) and, while the lane runs, enters its
  /// `uniqueRemoteAddress` callback. Quarantined UIDs are not rejected here: `completeHandshake`
  /// registers any admitted peer UID and answers requests, while `admit_user` still drops user
  /// messages from retired UIDs (`Association.scala:289-330`, `Handshake.scala:282-289`,
  /// `InboundQuarantineCheck.scala:43-76`). Replacing an existing UID records use for the new
  /// incarnation and drops the compression tables of the earlier one. Returns the reply to a request, which the caller sends on the control stream
  /// before the lane pulls again (`Handshake.scala:278-285`).
  #[must_use]
  pub fn complete_handshake(&mut self) -> Option<HandshakeReply> {
    let message = self.deferred.take()?;
    let (from, request) = match &message {
      | HandshakeMessage::Request(request) => (request.from(), true),
      | HandshakeMessage::Response(response) => (response.from(), false),
    };
    let renews = self.state.is_replaced_by(from.uid());
    self.publish_peer(from.uid());
    if renews {
      self.state.touch(self.clock.now_nanos());
    }
    request.then(|| HandshakeReply::new(HandshakeRsp::new(self.local.clone())))
  }

  /// Registers `uid` and, while the lane runs, enters its `uniqueRemoteAddress` callback. The callback
  /// itself records no use: the inbound stage did so on receipt (`Handshake.scala:95-101,255-259`).
  pub(crate) fn publish_peer(&mut self, uid: u64) {
    self.register_peer(uid);
    self.in_callback = self.phase.is_running();
    if self.in_callback {
      let next = self.phase.on_peer_known();
      if next != self.phase {
        self.phase = next;
        self.cancel_handshake_timers();
      }
    }
  }

  /// The lane's callback returned. A waiting first pull can now send the initial request.
  pub fn finish_callback(&mut self) {
    self.in_callback = false;
    match self.phase.callback_action(self.demand, self.deferred_deadline) {
      | CallbackAction::TimeOut => self.shut_down(HandshakePhase::TimedOut),
      | CallbackAction::FirstPull => self.pull(),
      | CallbackAction::Continue => {},
    }
  }

  /// Whether a message from `origin_uid`, other than a handshake, is delivered: the peer has or had this
  /// UID, and it is not quarantined ([`AssociationState::is_known_origin`]). Others are dropped.
  #[must_use]
  pub fn admit_user(&self, origin_uid: u64) -> bool {
    self.state.is_known_origin(origin_uid)
  }

  /// Cancels the lane (`postStop`): its timers and waiting messages go; an inbound handshake that
  /// waits for completion stays, and so do the timers of the inbound side ([`Self::stop_inbound`]).
  pub fn cancel(&mut self) {
    if let Some(next) = self.phase.on_stop() {
      self.shut_down(next);
    }
  }

  /// Restarts a lane that timed out or stopped; the association keeps its peer, retired UIDs, and
  /// inbound compression tables, and drops the outbound ones.
  pub fn restart_lane(&mut self) {
    if !self.phase.is_running() {
      if let Some(compression) = &mut self.compression {
        compression.on_lane_restart();
      }
      self.reset_lane();
    }
  }

  /// The inbound streams ended, so the advertisement timers of their decoder are cancelled. The lane, the
  /// compression tables, and the advertisements that wait in [`Self::take_advertisement`] stay
  /// (`ArteryTransport.scala:308`).
  pub fn stop_inbound(&mut self) {
    self.inbound_running = false;
    self.timers.cancel(TimerKey::AdvertiseActorRefs);
    self.timers.cancel(TimerKey::AdvertiseManifests);
  }

  /// Restarts the inbound side after [`Self::stop_inbound`]: a new decoder arms its
  /// advertisement timers, while the tables stay. Does nothing while the inbound side runs.
  pub fn restart_inbound(&mut self) {
    if self.inbound_running {
      return;
    }
    self.inbound_running = true;
    self.schedule_inbound_timers();
  }

  /// Quarantines the peer: its UID is marked retired while `peer_uid` stays set
  /// (`newQuarantined`, `ArteryTransport.scala:211-221`) and its compression tables are dropped,
  /// whatever the state of the lane (`Association.scala:554-606`). A running lane resets, a stopped one
  /// stays stopped. The inbound side goes on. Without a known peer nothing happens.
  pub fn quarantine_peer(&mut self) {
    if self.state.peer_uid().is_none() {
      return;
    }
    self.state.retire_peer();
    self.pending_advertisements.clear();
    if let Some(compression) = &mut self.compression {
      compression.on_quarantine();
    }
    if self.phase.is_running() {
      self.shut_down(HandshakePhase::Stopped);
      self.reset_lane();
    }
  }

  /// The local system's [`UniqueAddress`].
  #[must_use]
  pub const fn local(&self) -> &UniqueAddress {
    &self.local
  }

  /// The lane's phase.
  #[must_use]
  pub const fn phase(&self) -> HandshakePhase {
    self.phase
  }

  /// The association's peer.
  #[must_use]
  pub const fn state(&self) -> &AssociationState {
    &self.state
  }

  /// The compression settings configured for this association.
  #[must_use]
  pub const fn compression_settings(&self) -> &CompressionValues {
    self.compression_settings.values()
  }

  /// The largest compression tables this association accepts from its peer.
  pub(crate) const fn compression_limits(&self) -> CompressionLimits {
    self.compression_settings.limits()
  }

  /// Takes the next compression advertisement produced by a scheduled
  /// [`TimerKey::AdvertiseActorRefs`] or [`TimerKey::AdvertiseManifests`] timer firing.
  #[must_use]
  pub fn take_advertisement(&mut self) -> Option<CompressionMessage> {
    self.pending_advertisements.pop_front()
  }

  /// The compression tables shared with the current UID of the peer; `None` until a handshake completed.
  #[must_use]
  pub const fn compression(&self) -> Option<&AssociationCompression> {
    self.compression.as_ref()
  }

  /// The compression tables shared with the current UID of the peer, mutably; `None` until a handshake completed.
  pub const fn compression_mut(&mut self) -> Option<&mut AssociationCompression> {
    self.compression.as_mut()
  }

  /// The decoder's advertisement timer fired for `kind` (`Codecs.scala:407-418,597-603`).
  /// A first lookup can yield an empty table if the handshake completed before this tick.
  /// Origins still waiting for a handshake lose both counters when their timer fires.
  /// A running lane may start a new offer for a used peer. A pending offer is resent up to
  /// three times (`InboundCompressions.scala:159-205,523-575`).
  ///
  /// Pekko offers a table to every UID that is known and not quarantined, so a UID that was replaced but
  /// still sends gets one as well. The current incarnation of the peer ignores it, because it names the
  /// other UID (`ArteryTransport.scala:528-560`).
  #[must_use]
  pub fn advertise_used(&mut self, kind: TableKind) -> Vec<CompressionMessage> {
    self.pending_lookups.expire(kind);
    let lane_running = self.phase.is_running();
    let is_live = self.state.peer_uid().is_some_and(|uid| self.state.is_live_peer(uid));
    let current = self.compression.as_mut().filter(|_| is_live);
    current
      .into_iter()
      .chain(self.earlier_compression.values_mut())
      .filter_map(|tables| tables.next_advertisement(kind, &self.local, lane_running))
      .collect()
  }

  /// Applies a compression message of `origin_uid` and returns the acknowledgement to send. A
  /// message of an unknown or quarantined origin, or one naming another address, changes nothing.
  ///
  /// A table is installed only when it comes from the current UID (`ArteryTransport.scala:531-533,562-564`).
  /// An acknowledgement counts for the tables of the UID that it names, if they are open
  /// (`InboundCompressions.scala:147-152,180-185`).
  pub(crate) fn receive_compression(
    &mut self,
    origin_uid: u64,
    message: CompressionMessage,
  ) -> Option<CompressionMessage> {
    let (CompressionMessage::Advertisement { from, .. } | CompressionMessage::Ack { from, .. }) = &message;
    if from.address() != &self.remote || !self.admit_user(origin_uid) {
      return None;
    }
    let earlier = match &message {
      | CompressionMessage::Ack { from, .. } => self.earlier_compression.get_mut(&from.uid()),
      | CompressionMessage::Advertisement { .. } => None,
    };
    earlier.or(self.compression.as_mut())?.receive(message, &self.local)
  }

  /// A lookup precedes admission. Unknown origins have no tables to decode with yet.
  pub(crate) fn look_up(&mut self, origin_uid: u64, kind: TableKind) {
    match self.state.refusal(origin_uid) {
      | None => {
        if let Some(compression) = self.admitted_compression(origin_uid) {
          compression.look_up(kind);
        }
      },
      | Some(RefusedOrigin::Unknown) => self.pending_lookups.record(origin_uid, kind, self.compression_settings),
      | Some(RefusedOrigin::Quarantined) => {},
    }
  }

  /// The tables for a user message from `origin_uid`; `None` when it is not admitted
  /// ([`Self::admit_user`]). An earlier UID whose tables are closed starts from empty ones
  /// (`InboundCompressions.scala:128-129,144-145`), so no id resolves that the closed tables held.
  pub(crate) fn admitted_compression(&mut self, origin_uid: u64) -> Option<&mut AssociationCompression> {
    if !self.admit_user(origin_uid) {
      None
    } else if self.state.is_live_peer(origin_uid) {
      self.compression.as_mut()
    } else {
      let settings = self.compression_settings;
      let tables = self.earlier_compression.entry(origin_uid);
      Some(tables.or_insert_with(|| AssociationCompression::new(origin_uid, settings)))
    }
  }

  /// Whether downstream pulled and nothing was pushed since.
  #[must_use]
  pub const fn has_demand(&self) -> bool {
    self.demand
  }

  /// Whether upstream offered a message the lane has not taken.
  #[must_use]
  pub const fn has_offer(&self) -> bool {
    self.offered.is_some()
  }

  /// Whether a user message waits behind an injected `HandshakeReq`.
  #[must_use]
  pub const fn has_pending(&self) -> bool {
    self.pending.is_some()
  }

  /// Whether the next user message is preceded by a `HandshakeReq`.
  #[must_use]
  pub const fn injection_due(&self) -> bool {
    self.injection_due
  }

  /// The admitted handshake that waits for completion.
  #[must_use]
  pub const fn deferred(&self) -> Option<&HandshakeMessage> {
    self.deferred.as_ref()
  }

  /// Whether the lane's completion callback runs.
  #[must_use]
  pub const fn in_callback(&self) -> bool {
    self.in_callback
  }

  /// Whether the association has been idle for at least the liveness probe interval.
  #[must_use]
  pub fn idle_long_enough(&self) -> bool {
    let idle = self.clock.now_nanos().saturating_sub(self.state.last_used_nanos());
    self.settings.liveness_probe_interval.is_some_and(|interval| u128::from(idle) >= interval.as_nanos())
  }

  /// The outlet.
  #[must_use]
  pub const fn outlet(&self) -> &O {
    &self.outlet
  }

  /// The outlet, for a control lane to send replies on.
  pub const fn outlet_mut(&mut self) -> &mut O {
    &mut self.outlet
  }

  /// The timer port.
  #[must_use]
  pub const fn timers(&self) -> &T {
    &self.timers
  }

  /// The clock.
  #[must_use]
  pub const fn clock(&self) -> &C {
    &self.clock
  }

  fn register_peer(&mut self, uid: u64) {
    let replaced = self.state.is_replaced_by(uid);
    self.state.register(uid);
    if replaced {
      // This closes the tables of the replaced UID, and no other ones (`Association.scala:313-322`).
      self.pending_advertisements.clear();
      self.compression = self.earlier_compression.remove(&uid);
    }
    let compression =
      self.compression.get_or_insert_with(|| AssociationCompression::new(uid, self.compression_settings));
    self.pending_lookups.on_handshake(uid, compression);
  }

  /// Arms the advertisement timers of the decoder (`preStart`, `Codecs.scala:411-418`).
  fn schedule_inbound_timers(&mut self) {
    let CompressionValues { actor_refs, manifests, .. } = *self.compression_settings.values();
    for (key, table) in [(TimerKey::AdvertiseActorRefs, actor_refs), (TimerKey::AdvertiseManifests, manifests)] {
      if table.enabled() && !table.advertisement_interval.is_zero() {
        self.timers.schedule_with_fixed_delay(key, table.advertisement_interval);
      }
    }
  }

  fn start_lane(&mut self) {
    self.timers.schedule_once(TimerKey::HandshakeTimeout, self.settings.timeout);
    if let Some(interval) = self.settings.liveness_probe_interval {
      self.timers.schedule_with_fixed_delay(TimerKey::LivenessProbe, interval);
    }
  }

  fn reset_lane(&mut self) {
    self.phase = HandshakePhase::Start;
    self.demand = false;
    self.offered = None;
    self.pending = None;
    self.injection_due = false;
    self.in_callback = false;
    self.deferred_deadline = false;
    self.input_after_probe = false;
    self.state.touch(self.clock.now_nanos());
    self.start_lane();
  }

  fn shut_down(&mut self, phase: HandshakePhase) {
    self.phase = phase;
    self.demand = false;
    self.offered = None;
    self.pending = None;
    self.in_callback = false;
    self.deferred_deadline = false;
    self.input_after_probe = false;
    self.cancel_handshake_timers();
    self.timers.cancel(TimerKey::InjectHandshake);
    self.timers.cancel(TimerKey::LivenessProbe);
  }

  fn cancel_handshake_timers(&mut self) {
    self.timers.cancel(TimerKey::HandshakeRetry);
    self.timers.cancel(TimerKey::HandshakeTimeout);
  }

  fn push_handshake_req(&mut self) {
    self.injection_due = false;
    self.timers.schedule_once(TimerKey::InjectHandshake, self.settings.inject_interval);
    self.state.touch(self.clock.now_nanos());
    if self.demand {
      self.demand = false;
      self.outlet.push(OutboundItem::HandshakeReq(HandshakeReq::new(self.local.clone(), self.remote.clone())));
    }
  }

  fn push_user(&mut self, message: M) {
    self.demand = false;
    match &self.compression {
      | Some(compression) => self.outlet.push_user(message, compression),
      | None => self.outlet.push(OutboundItem::User(message)),
    }
  }

  fn probe_liveness(&mut self) {
    // Only the reply marks the association as used (`Handshake.scala:176-178`), so an idle peer
    // that does not answer still reaches `quarantine-idle-outbound-after`.
    if self.phase.passes_user_messages() && self.demand && self.pending.is_none() && self.idle_long_enough() {
      self.demand = false;
      self.input_after_probe = true;
      self.outlet.push(OutboundItem::HandshakeReq(HandshakeReq::new(self.local.clone(), self.remote.clone())));
    }
  }
}

impl<M, O, C> ArteryAssociation<M, O, SchedulerRemoteTimer, C>
where
  O: HandshakeOutlet<M>,
  C: RemoteClockPort,
{
  /// Takes a signal that the scheduler sent to the owner of this association, and runs
  /// [`on_timer`](Self::on_timer) when its timer still counts.
  ///
  /// # Errors
  ///
  /// The [`ScheduleError`] with which the scheduler refused a timer. The side it belongs to then waits
  /// for nothing, so the owner ends the lane ([`Self::cancel`]) and the inbound side
  /// ([`Self::stop_inbound`]), as a stage of Pekko fails.
  pub fn receive_timer(&mut self, signal: &RemoteTimerSignal) -> Result<(), ScheduleError> {
    if let Some(key) = self.timers.accept(signal)? {
      self.on_timer(key);
    }
    Ok(())
  }
}
