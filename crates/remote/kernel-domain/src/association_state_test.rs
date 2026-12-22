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

use super::{
  AssociationIncarnation, InboundDeliveryDecision, IncarnationTransition, RemoteUidState, UidQuarantineStatus,
  UidRegistrationDecision,
};

#[test]
fn incarnation_initial_same_peer_and_delayed_old_uid_transitions() {
  let initial = AssociationIncarnation::new();
  assert_eq!((initial.incarnation(), initial.peer_uid()), (1, None));
  assert_eq!(initial.uid_state(UidQuarantineStatus::NotQuarantined), RemoteUidState::UidUnknown);

  let (reg, t1) = initial.complete_handshake(10);
  assert_eq!((reg.incarnation(), reg.peer_uid(), t1), (1, Some(10), IncarnationTransition::InitialRegistration));
  assert!(!t1.renews_last_used());
  assert_eq!(reg.uid_state(UidQuarantineStatus::NotQuarantined), RemoteUidState::UidKnown);
  assert_eq!(reg.uid_state(UidQuarantineStatus::HarmlessQuarantined), RemoteUidState::UidQuarantined);

  let (same, t2) = reg.complete_handshake(10);
  assert_eq!((same, t2, t2.renews_last_used()), (reg, IncarnationTransition::Unchanged, false));

  let (inc2, t3) = same.complete_handshake(20);
  assert_eq!(
    (inc2.incarnation(), inc2.peer_uid(), t3, t3.renews_last_used()),
    (2, Some(20), IncarnationTransition::NewIncarnation { previous_uid: 10 }, true)
  );

  let (delayed, t4) = inc2.complete_handshake(10);
  assert_eq!(
    (delayed.incarnation(), delayed.peer_uid(), t4, t4.renews_last_used()),
    (3, Some(10), IncarnationTransition::NewIncarnation { previous_uid: 20 }, true)
  );
}

#[test]
fn uid_registration_and_inbound_delivery_decisions() {
  let self_rej = UidRegistrationDecision::evaluate(true, 1, None);
  assert_eq!(
    (self_rej, self_rej.permits_completion(), self_rej.sends_quarantined()),
    (UidRegistrationDecision::RejectedSelfAddress, false, false,)
  );
  let reg = UidRegistrationDecision::evaluate(false, 1, None);
  assert_eq!(
    (reg, reg.permits_completion(), reg.sends_quarantined()),
    (UidRegistrationDecision::Registered, true, false)
  );
  let owned = UidRegistrationDecision::evaluate(false, 1, Some(1));
  assert_eq!(
    (owned, owned.permits_completion(), owned.sends_quarantined()),
    (UidRegistrationDecision::AlreadyOwned, true, false,)
  );
  let col = UidRegistrationDecision::evaluate(false, 2, Some(1));
  assert_eq!(
    (col, col.permits_completion(), col.sends_quarantined()),
    (UidRegistrationDecision::Collision { existing_owner: 1 }, false, true,)
  );

  assert_eq!(
    InboundDeliveryDecision::evaluate(10, 1, Some(1), Some(10), UidQuarantineStatus::NotQuarantined),
    InboundDeliveryDecision::Deliver
  );
  assert!(InboundDeliveryDecision::Deliver.is_delivered());
  assert_eq!(
    InboundDeliveryDecision::evaluate(10, 2, Some(1), Some(10), UidQuarantineStatus::NotQuarantined),
    InboundDeliveryDecision::DropUidOwnerMismatch
  );
  assert_eq!(
    InboundDeliveryDecision::evaluate(10, 1, None, Some(10), UidQuarantineStatus::NotQuarantined),
    InboundDeliveryDecision::DropUnknownOrigin
  );
  assert_eq!(
    InboundDeliveryDecision::evaluate(10, 1, Some(1), Some(20), UidQuarantineStatus::NotQuarantined),
    InboundDeliveryDecision::DropUnknownOrigin
  );
  assert_eq!(
    InboundDeliveryDecision::evaluate(10, 1, Some(1), Some(10), UidQuarantineStatus::Quarantined),
    InboundDeliveryDecision::DropQuarantined
  );
  assert_eq!(
    InboundDeliveryDecision::evaluate(10, 1, Some(1), Some(10), UidQuarantineStatus::HarmlessQuarantined),
    InboundDeliveryDecision::DropHarmlessQuarantined
  );
}
