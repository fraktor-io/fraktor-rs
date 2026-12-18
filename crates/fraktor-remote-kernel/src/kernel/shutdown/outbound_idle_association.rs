// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sans-IO outbound idle stream shutdown for one Artery association
//! (`Association.scala:549-760`, `Association.scala:1210-1238`).

use alloc::collections::BTreeSet;
use core::time::Duration;

use super::{IdleShutdownSettings, OutboundStreamState};
use crate::kernel::quarantine::inbound_quarantine_check::QuarantineOriginPolicy;

/// Outbound idle shutdown state machine for one remote address.
///
/// Time is injected as monotonic instants. Every timer is an owned deadline that is cleared on
/// cancellation, so a tick after quarantine abort or removal has nothing left to fire.
#[derive(Debug, Clone)]
pub struct OutboundIdleAssociation {
  settings: IdleShutdownSettings,
  ordinary: OutboundStreamState,
  control: OutboundStreamState,
  control_idle_kill: bool,
  last_used: Duration,
  idle_timer: Option<Duration>,
  stop_quarantined_timer: Option<Duration>,
  peer_uid: Option<u64>,
  quarantined: BTreeSet<u64>,
  harmless: BTreeSet<u64>,
  compression_origins: BTreeSet<u64>,
}

impl OutboundIdleAssociation {
  /// Creates an association whose control and ordinary streams were materialized at `now`,
  /// arming the idle timer (`setupIdleTimer`).
  #[must_use]
  pub fn new(settings: IdleShutdownSettings, now: Duration) -> Self {
    Self {
      settings,
      ordinary: OutboundStreamState::Active,
      control: OutboundStreamState::Active,
      control_idle_kill: true,
      last_used: now,
      idle_timer: Some(now.saturating_add(settings.idle_timer_initial_delay())),
      stop_quarantined_timer: None,
      peer_uid: None,
      quarantined: BTreeSet::new(),
      harmless: BTreeSet::new(),
      compression_origins: BTreeSet::new(),
    }
  }

  /// State of the ordinary outbound stream.
  #[must_use]
  pub const fn ordinary_state(&self) -> OutboundStreamState {
    self.ordinary
  }

  /// State of the outbound control stream.
  #[must_use]
  pub const fn control_state(&self) -> OutboundStreamState {
    self.control
  }

  /// Whether the control stream's transport connection is open (`controlIdleKillSwitch.isDefined`).
  #[must_use]
  pub const fn has_control_idle_kill_switch(&self) -> bool {
    self.control_idle_kill
  }

  /// Instant of the last outbound traffic (`lastUsedTimestamp`).
  #[must_use]
  pub const fn last_used(&self) -> Duration {
    self.last_used
  }

  /// Current peer UID, or `None` before the first handshake.
  #[must_use]
  pub const fn peer_uid(&self) -> Option<u64> {
    self.peer_uid
  }

  /// Next idle timer tick, or `None` once the timer was cancelled.
  #[must_use]
  pub const fn idle_timer_due(&self) -> Option<Duration> {
    self.idle_timer
  }

  /// Deadline of the armed `stop-quarantined-after-idle` timer, if any.
  #[must_use]
  pub const fn stop_quarantined_due(&self) -> Option<Duration> {
    self.stop_quarantined_timer
  }

  /// Whether the association was removed after quarantine (`isRemovedAfterQuarantined`).
  #[must_use]
  pub fn is_removed(&self) -> bool {
    self.control == OutboundStreamState::Removed
  }

  /// Origin UIDs with live inbound compression tables (`currentCompressionOriginUids`).
  #[must_use]
  pub const fn compression_origins(&self) -> &BTreeSet<u64> {
    &self.compression_origins
  }

  /// Quarantine policy of `uid` for `InboundQuarantineCheck`.
  #[must_use]
  pub fn quarantine_policy(&self, uid: u64) -> QuarantineOriginPolicy {
    QuarantineOriginPolicy::new(
      self.peer_uid == Some(uid),
      self.quarantined.contains(&uid),
      self.harmless.contains(&uid),
    )
  }

  /// Completes a handshake with `uid` at `now`.
  ///
  /// A new UID starts a new incarnation (`AssociationState.newIncarnation`): it resets the idle
  /// age, cancels `stop-quarantined-after-idle`, and clears the previous UID's inbound
  /// compression. A quarantined incarnation cannot associate again; only a restarted system with
  /// a new UID can.
  pub fn complete_handshake(&mut self, uid: u64, now: Duration) -> bool {
    if self.is_removed() || self.quarantined.contains(&uid) {
      return false;
    }
    if let Some(previous) = self.peer_uid.filter(|previous| *previous != uid) {
      self.compression_origins.remove(&previous);
      self.last_used = now;
      self.stop_quarantined_timer = None;
    }
    self.peer_uid = Some(uid);
    self.compression_origins.insert(uid);
    true
  }

  /// Sends an ordinary message at `now`, restarting a stopped stream lazily.
  ///
  /// Returns `false` when the message goes to dead letters because the association was removed
  /// or the current peer UID is quarantined.
  pub fn send(&mut self, now: Duration) -> bool {
    if self.is_removed() || self.is_current_quarantined() {
      return false;
    }
    self.last_used = now;
    self.ordinary = OutboundStreamState::Active;
    true
  }

  /// Sends a control message at `now`, reopening the control stream and its connection.
  ///
  /// Control messages are injected after `OutboundHandshake`, so they leave the idle age alone.
  /// Rematerializing the control stream re-arms an idle timer cancelled by a quarantine abort
  /// (`setupIdleTimer`), and a send to a quarantined peer restarts `stop-quarantined-after-idle`
  /// (`Association.sendControl`).
  pub fn send_control(&mut self, now: Duration) -> bool {
    if self.is_removed() {
      return false;
    }
    if self.idle_timer.is_none() {
      self.idle_timer = Some(now.saturating_add(self.settings.idle_timer_initial_delay()));
    }
    if self.is_current_quarantined() {
      self.stop_quarantined_timer = Some(now.saturating_add(self.settings.stop_quarantined_after_idle));
    }
    self.control = OutboundStreamState::Active;
    self.control_idle_kill = true;
    true
  }

  /// Quarantines `uid` at `now` when it is the current, not yet quarantined peer.
  ///
  /// Resets the idle age (`AssociationState.newQuarantined`), clears the UID's inbound
  /// compression, and arms `stop-quarantined-after-idle`.
  pub fn quarantine(&mut self, uid: u64, harmless: bool, now: Duration) -> bool {
    if self.is_removed() || self.peer_uid != Some(uid) || !self.quarantined.insert(uid) {
      return false;
    }
    self.last_used = now;
    if harmless {
      self.harmless.insert(uid);
    }
    self.compression_origins.remove(&uid);
    self.stop_quarantined_timer = Some(now.saturating_add(self.settings.stop_quarantined_after_idle));
    true
  }

  /// Fires every timer due at or before `now` in deadline order; the idle timer wins ties.
  ///
  /// The idle timer has fixed-delay semantics: a late tick runs once with `now` as its clock and
  /// the next tick is scheduled `stop-idle-outbound-after / 2` after it.
  pub fn advance(&mut self, now: Duration) {
    loop {
      let idle = self.idle_timer.filter(|due| *due <= now);
      let stop = self.stop_quarantined_timer.filter(|due| *due <= now);
      match (idle, stop) {
        | (Some(idle_due), Some(stop_due)) if stop_due < idle_due => self.fire_stop_quarantined(),
        | (Some(_), _) => self.fire_idle_timer(now),
        | (None, Some(_)) => self.fire_stop_quarantined(),
        | (None, None) => return,
      }
    }
  }

  /// Removes the association when unused for `remove-quarantined-association-after` while its
  /// UID is quarantined or unknown, cancelling every timer (`removeUnusedQuarantined`).
  pub fn remove_if_unused(&mut self, now: Duration) -> bool {
    let unused = now.saturating_sub(self.last_used) >= self.settings.remove_quarantined_association_after;
    if self.is_removed() || !unused || !(self.peer_uid.is_none() || self.is_current_quarantined()) {
      return false;
    }
    self.ordinary = OutboundStreamState::Removed;
    self.control = OutboundStreamState::Removed;
    self.control_idle_kill = false;
    self.idle_timer = None;
    self.stop_quarantined_timer = None;
    true
  }

  fn is_current_quarantined(&self) -> bool {
    self.peer_uid.is_some_and(|uid| self.quarantined.contains(&uid))
  }

  fn fire_idle_timer(&mut self, now: Duration) {
    let next = now.saturating_add(self.settings.idle_timer_interval());
    self.idle_timer = (next > now).then_some(next);
    let idle_for = now.saturating_sub(self.last_used);
    if idle_for >= self.settings.quarantine_idle_outbound_after && !self.is_current_quarantined() {
      match self.peer_uid {
        | Some(uid) => {
          self.quarantine(uid, false, now);
        },
        | None => self.abort_quarantined(),
      }
    } else if idle_for >= self.settings.stop_idle_outbound_after {
      if self.ordinary == OutboundStreamState::Active {
        self.ordinary = OutboundStreamState::StoppedIdle;
      }
      if self.control == OutboundStreamState::Active {
        self.control_idle_kill = false;
      }
    }
  }

  fn fire_stop_quarantined(&mut self) {
    self.stop_quarantined_timer = None;
    if self.is_current_quarantined() {
      self.abort_quarantined();
    }
  }

  fn abort_quarantined(&mut self) {
    self.idle_timer = None;
    self.control_idle_kill = false;
    for stream in [&mut self.ordinary, &mut self.control] {
      if *stream == OutboundStreamState::Active {
        *stream = OutboundStreamState::StoppedQuarantined;
      }
    }
  }
}
