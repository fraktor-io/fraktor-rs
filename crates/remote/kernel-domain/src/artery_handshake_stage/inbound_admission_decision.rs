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

//! The successive inbound gates (Handshake.scala:247-335, InboundQuarantineCheck.scala:43-84).

use super::InboundGateAction;

/// A request counts on every lane. A response is a handshake message only on the
/// control lane. Once classified, the same admission rule applies on all lanes.
#[must_use]
pub const fn decide_inbound_gate(
  handshake_complete: bool,
  is_handshake_msg: bool,
  is_quarantined: bool,
  _in_control_stream: bool,
) -> InboundGateAction {
  if is_handshake_msg {
    InboundGateAction::CompleteHandshake
  } else if !handshake_complete {
    InboundGateAction::DropUnauthenticated
  } else if is_quarantined {
    InboundGateAction::DropAndNotifyQuarantined
  } else {
    InboundGateAction::Forward
  }
}

/// Avoids notification loops and starting an outbound stream just for a heartbeat.
#[must_use]
pub const fn notify_quarantine(harmless: bool, propagate: bool, heartbeat: bool, notice: bool) -> bool {
  (!harmless || propagate) && !heartbeat && !notice
}

/// Which incarnation to publish to outbound listeners after address validation.
///
/// A previous incarnation can still have a valid return address. Neither a
/// superseded nor a quarantined origin may take ownership of the live lane.
/// Incarnation identifiers are opaque, so a smaller fresh value is valid.
#[must_use]
pub const fn registration_candidate(uid: u64, superseded: bool, quarantined: bool) -> Option<u64> {
  if superseded || quarantined {
    None
  } else {
    Some(uid)
  }
}
