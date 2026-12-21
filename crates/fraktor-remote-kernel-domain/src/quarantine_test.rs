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

use super::{QuarantineStreamState, QuarantinedNoticeDecision};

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

#[test]
fn quarantined_notice_publishes_only_on_exact_address_and_uid_match() {
  let matched = QuarantinedNoticeDecision::evaluate(true, 42, 42);
  assert_eq!(matched, QuarantinedNoticeDecision::Publish);
  assert!(matched.should_publish());

  let stale_uid = QuarantinedNoticeDecision::evaluate(true, 42, 43);
  assert_eq!(stale_uid, QuarantinedNoticeDecision::Ignore);
  assert!(!stale_uid.should_publish());

  let wrong_address = QuarantinedNoticeDecision::evaluate(false, 42, 42);
  assert_eq!(wrong_address, QuarantinedNoticeDecision::Ignore);
  assert!(!wrong_address.should_publish());

  let both_mismatch = QuarantinedNoticeDecision::evaluate(false, 42, 99);
  assert_eq!(both_mismatch, QuarantinedNoticeDecision::Ignore);
  assert!(!both_mismatch.should_publish());
}
