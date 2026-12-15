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

use super::QuarantineStreamState;

#[test]
fn removed_association_rejects_inbound_whether_or_not_a_frame_is_parked() {
  assert!(!QuarantineStreamState::Removed.admits_inbound(false));
  assert!(!QuarantineStreamState::Removed.admits_inbound(true));
}

#[test]
fn live_association_admits_inbound_only_into_an_empty_slot() {
  for state in [QuarantineStreamState::Active, QuarantineStreamState::Idle] {
    assert!(state.admits_inbound(false));
    assert!(!state.admits_inbound(true));
  }
}
