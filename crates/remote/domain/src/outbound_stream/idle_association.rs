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

//! How long an association was not used (`Association.scala:687-747`, `1210-1230`).

use super::IdleAction;
use crate::association_state::RemoteUidState;

/// An association that has sent nothing for some time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleAssociation {
  idle_nanos: u64,
  uid_state: RemoteUidState,
}

impl IdleAssociation {
  /// The association that was last used at `last_used_nanos`, on the clock that shows `now_nanos`.
  #[must_use]
  pub const fn at(now_nanos: u64, last_used_nanos: u64, uid_state: RemoteUidState) -> Self {
    Self { idle_nanos: now_nanos.saturating_sub(last_used_nanos), uid_state }
  }

  /// What a tick of the idle timer does (`Association.scala:695-745`).
  #[must_use]
  pub const fn on_tick(self, stop_after_nanos: u64, quarantine_after_nanos: u64) -> IdleAction {
    let is_quarantined = matches!(self.uid_state, RemoteUidState::UidQuarantined);
    if self.idle_nanos >= quarantine_after_nanos && !is_quarantined {
      IdleAction::Quarantine
    } else if self.idle_nanos >= stop_after_nanos {
      IdleAction::StopStreams
    } else {
      IdleAction::Nothing
    }
  }

  /// Whether the streams stop although the quarantine of a tick was ignored, because the peer has no UID
  /// (`Association.scala:703-708`).
  #[must_use]
  pub const fn stops_without_uid(self, quarantine_after_nanos: u64) -> bool {
    matches!(self.uid_state, RemoteUidState::UidUnknown) && self.idle_nanos >= quarantine_after_nanos
  }

  /// Whether the transport removes the association (`Association.scala:1222-1226`).
  #[must_use]
  pub const fn is_removable(self, remove_after_nanos: u64) -> bool {
    !matches!(self.uid_state, RemoteUidState::UidKnown) && self.idle_nanos >= remove_after_nanos
  }
}
