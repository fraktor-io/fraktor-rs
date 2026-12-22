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

use super::{NodeReachability, RecoveryDecision, ReentrancyDecision, UnreachableDecision, WatchedNodeState};

#[test]
fn zero_watched_node_is_excluded_from_heartbeats() {
  let state = WatchedNodeState::default();
  assert_eq!((state.watched_count(), state.reachability()), (0, NodeReachability::Reachable));
  assert!(state.reachability().is_reachable() && !state.should_send_heartbeat(false, false));
  let watched = state.register_watch();
  assert!(watched.watched_count() == 1 && watched.should_send_heartbeat(false, false));
  assert!(!watched.should_send_heartbeat(true, false) && !watched.should_send_heartbeat(false, true));
  let (unwatched, removed_last) = watched.unregister_watch();
  assert!(removed_last && unwatched.watched_count() == 0 && !unwatched.should_send_heartbeat(false, false));
  assert_eq!(unwatched.unregister_watch(), (unwatched, false));
}

#[test]
fn unreachable_emits_address_terminated_at_most_once_and_ignores_unwatched() {
  let unwatched = WatchedNodeState::new();
  let (next, dec) = unwatched.mark_unreachable(true);
  assert_eq!((next, dec), (unwatched, UnreachableDecision::IgnoredUnwatched));
  assert!(!dec.emits_address_terminated() && !dec.triggers_quarantine());
  let watched = unwatched.register_watch().register_watch();
  let (unreach, dec1) = watched.mark_unreachable(true);
  assert!(unreach.reachability().is_unreachable() && !unreach.should_send_heartbeat(false, false));
  assert_eq!(dec1, UnreachableDecision::EmitAddressTerminated { trigger_quarantine: true });
  assert!(dec1.emits_address_terminated() && dec1.triggers_quarantine());
  let (still_unreach, dec2) = unreach.mark_unreachable(true);
  assert_eq!((still_unreach, dec2), (unreach, UnreachableDecision::AlreadyUnreachable));
  assert!(!dec2.emits_address_terminated());
  let (dec_count, removed_last) = still_unreach.unregister_watch();
  assert!(!removed_last && dec_count.watched_count() == 1 && dec_count.reachability().is_unreachable());
}

#[test]
fn recovery_clears_unreachable_unless_quarantined() {
  let watched = WatchedNodeState::new().register_watch();
  let (already, dec0) = watched.mark_reachable();
  assert_eq!((already, dec0), (watched, RecoveryDecision::AlreadyReachable));
  assert!(!dec0.cleared_unreachable());
  let (unreach, dec_u) = watched.mark_unreachable(false);
  assert!(dec_u.emits_address_terminated() && !dec_u.triggers_quarantine());
  let (recovered, dec_r) = unreach.mark_reachable();
  assert!(
    dec_r.cleared_unreachable()
      && recovered.reachability().is_reachable()
      && recovered.should_send_heartbeat(false, false)
  );
  let quarantined = recovered.mark_unreachable(true).0.mark_quarantined();
  assert!(quarantined.reachability().is_quarantined() && !quarantined.should_send_heartbeat(false, false));
  let (still_q, dec_q) = quarantined.mark_reachable();
  assert_eq!((still_q, dec_q), (quarantined, RecoveryDecision::BlockedByQuarantine));
  assert!(
    !dec_q.cleared_unreachable() && quarantined.mark_unreachable(true).1 == UnreachableDecision::AlreadyQuarantined
  );
  let (zero_q, removed_last) = quarantined.unregister_watch();
  assert!(removed_last && zero_q.watched_count() == 0 && zero_q.reachability().is_quarantined());
}

#[test]
fn callback_reentrancy_defers_during_publication_and_rejects_when_stopped() {
  let immediate = ReentrancyDecision::evaluate(false, false);
  let deferred = ReentrancyDecision::evaluate(false, true);
  assert!(immediate.applies_immediately() && !immediate.is_deferred());
  assert!(!deferred.applies_immediately() && deferred.is_deferred());
  assert_eq!(ReentrancyDecision::evaluate(true, false), ReentrancyDecision::RejectStopped);
  assert_eq!(ReentrancyDecision::evaluate(true, true), ReentrancyDecision::RejectStopped);
}
