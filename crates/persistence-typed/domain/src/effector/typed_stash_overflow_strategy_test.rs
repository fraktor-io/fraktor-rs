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

extern crate std;

use self::std::string::ToString;
use super::TypedStashOverflowStrategy as Strategy;
use crate::effector::{decide_typed_stash_overflow, TypedStashOverflowOutcome};

#[test]
fn typed_policy_defaults_to_drop_and_accepts_only_drop_or_fail() {
  assert_eq!(Strategy::default(), Strategy::Drop);
  for (text, expected) in [("DROP", Strategy::Drop), ("FaIl", Strategy::Fail)] {
    assert_eq!(Strategy::parse_config_str(text), Ok(expected));
  }
  for text in ["", "reply", "discard", " fail"] {
    let error = Strategy::parse_config_str(text).unwrap_err();
    assert_eq!(error.to_string(), std::format!("Unknown value for stash-overflow-strategy: [{text}]"));
  }
}

#[test]
fn only_the_failing_strategy_stops_the_actor() {
  for (policy, stops, outcome) in [
    (Strategy::Drop, false, TypedStashOverflowOutcome::DropAndPublish),
    (Strategy::Fail, true, TypedStashOverflowOutcome::FailActor),
  ] {
    assert_eq!(policy.stops_actor(), stops);
    assert_eq!(decide_typed_stash_overflow(policy), outcome);
  }
}
