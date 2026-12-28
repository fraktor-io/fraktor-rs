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
use crate::effector::{decide_typed_stash_overflow, StashOverflowStrategy, TypedStashOverflowOutcome};

#[test]
fn typed_policy_defaults_to_drop_and_accepts_only_drop_or_fail() {
  assert_eq!(Strategy::default(), Strategy::Drop);
  for (text, expected) in [("DROP", Strategy::Drop), ("FaIl", Strategy::Fail)] {
    assert_eq!(Strategy::parse_config_str(text), Ok(expected));
    assert_eq!(Strategy::from_general_strategy(expected.into_general_strategy()), expected);
  }
  for text in ["", "reply", "discard", " fail"] {
    let error = Strategy::parse_config_str(text).unwrap_err();
    assert_eq!(error.to_string(), std::format!("Unknown value for stash-overflow-strategy: [{text}]"));
  }
}

#[test]
fn only_the_failing_strategy_stops_the_actor() {
  for policy in [StashOverflowStrategy::Fail, StashOverflowStrategy::Discard, StashOverflowStrategy::Reply] {
    let typed = Strategy::from_general_strategy(policy);
    let outcome = decide_typed_stash_overflow(typed);
    assert_eq!(typed.stops_actor(), policy.stops_actor());
    assert_eq!(outcome == TypedStashOverflowOutcome::FailActor, policy.stops_actor());
  }
}
