// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`TestKitSettings`](super::TestKitSettings).

use std::time::Duration;

use super::{TestKitSettings, TIME_FACTOR_ENV};

use std::env;
#[test]
fn new_takes_the_time_factor_from_the_environment() {
  let expected = TestKitSettings::time_factor_from_env_value(env::var(TIME_FACTOR_ENV).ok().as_deref());

  assert_eq!(TestKitSettings::new().time_factor(), expected);
}

#[test]
fn an_unset_time_factor_variable_gives_one() {
  assert_eq!(TestKitSettings::time_factor_from_env_value(None), 1.0);
}

#[test]
fn a_time_factor_variable_that_is_not_a_finite_positive_number_gives_one() {
  for text in ["", "three", "0", "-2", "NaN", "inf", "1.5x"] {
    assert_eq!(TestKitSettings::time_factor_from_env_value(Some(text)), 1.0, "{text:?}");
  }
}

#[test]
fn a_positive_time_factor_variable_is_the_factor() {
  assert_eq!(TestKitSettings::time_factor_from_env_value(Some("3")), 3.0);
  assert_eq!(TestKitSettings::time_factor_from_env_value(Some(" 2.5 ")), 2.5);
  assert_eq!(TestKitSettings::time_factor_from_env_value(Some("0.5")), 0.5);
}

#[test]
fn every_default_timeout_is_dilated_by_the_time_factor() {
  let settings = TestKitSettings::with_time_factor(3.0);

  assert_eq!(settings.single_expect_default_timeout(), Duration::from_secs(9));
  assert_eq!(settings.expect_no_message_default_timeout(), Duration::from_millis(300));
  assert_eq!(settings.default_timeout(), Duration::from_secs(15));
  assert_eq!(settings.filter_leeway(), Duration::from_secs(9));
  assert_eq!(settings.default_actor_system_shutdown_timeout(), Duration::from_secs(30));
}
