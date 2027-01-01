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

use super::{PayloadVerdict, TerminationState};

const STATES: [TerminationState; 4] =
  [TerminationState::Pending, TerminationState::Failing, TerminationState::Completed, TerminationState::Failed];

#[test]
fn a_failed_report_is_kept_until_the_end() {
  let expected = [
    (TerminationState::Failing, PayloadVerdict::Keep),
    (TerminationState::Failing, PayloadVerdict::Keep),
    (TerminationState::Completed, PayloadVerdict::HandBack),
    (TerminationState::Failed, PayloadVerdict::HandBack),
  ];
  assert_eq!(STATES.map(TerminationState::report_failed), expected);
}

#[test]
fn a_failed_report_decides_over_the_end() {
  let expected = [
    (TerminationState::Completed, PayloadVerdict::Keep),
    (TerminationState::Failed, PayloadVerdict::HandBack),
    (TerminationState::Completed, PayloadVerdict::HandBack),
    (TerminationState::Failed, PayloadVerdict::HandBack),
  ];
  assert_eq!(STATES.map(TerminationState::complete), expected);
}

#[test]
fn only_an_end_has_ended() {
  assert_eq!(STATES.map(TerminationState::has_ended), [false, false, true, true]);
}
