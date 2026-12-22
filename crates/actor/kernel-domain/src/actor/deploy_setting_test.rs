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

use alloc::string::String;

use super::DeploySetting;

#[test]
fn a_given_setting_wins_and_an_unset_one_falls_back() {
  assert_eq!(DeploySetting::Given(1).with_fallback(DeploySetting::Given(2)), DeploySetting::Given(1));
  assert_eq!(DeploySetting::NotGiven.with_fallback(DeploySetting::Given(2)), DeploySetting::Given(2));
  assert_eq!(DeploySetting::Given(1).with_fallback(DeploySetting::NotGiven), DeploySetting::Given(1));
  assert_eq!(DeploySetting::<u8>::NotGiven.with_fallback(DeploySetting::NotGiven), DeploySetting::NotGiven);
}

#[test]
fn layering_is_associative() {
  let settings = [DeploySetting::NotGiven, DeploySetting::Given(1), DeploySetting::Given(2)];
  for a in &settings {
    for b in &settings {
      for c in &settings {
        assert_eq!(
          a.clone().with_fallback(b.clone()).with_fallback(c.clone()),
          a.clone().with_fallback(b.clone().with_fallback(c.clone()))
        );
      }
    }
  }
}

#[test]
fn an_empty_name_is_unset() {
  assert_eq!(DeploySetting::Given(String::new()).name(), DeploySetting::NotGiven);
  assert_eq!(DeploySetting::Given(String::from("d")).name(), DeploySetting::Given(String::from("d")));
  assert_eq!(DeploySetting::<String>::NotGiven.name(), DeploySetting::NotGiven);
}

#[test]
fn an_unset_setting_reads_the_default() {
  assert_eq!(DeploySetting::NotGiven.given_or(&5), &5);
  assert_eq!(DeploySetting::Given(9).given_or(&5), &9);
  assert_eq!(DeploySetting::<u8>::NotGiven.given(), None);
}

#[test]
fn a_value_converts_into_a_given_setting_and_the_default_is_unset() {
  let given: DeploySetting<u8> = 3.into();
  assert_eq!(given, DeploySetting::Given(3));
  assert_eq!(DeploySetting::<u8>::default(), DeploySetting::NotGiven);
}

#[test]
fn a_name_converts_into_a_given_name() {
  let given: DeploySetting<String> = "my-dispatcher".into();
  assert_eq!(given, DeploySetting::Given(String::from("my-dispatcher")));
}

#[test]
fn two_given_objects_are_layered_key_by_key_and_otherwise_one_wins() {
  let layer =
    |mine: (Option<u8>, Option<u8>), theirs: (Option<u8>, Option<u8>)| (mine.0.or(theirs.0), mine.1.or(theirs.1));
  let lower = DeploySetting::Given((None, Some(9)));
  let upper = DeploySetting::Given((Some(2), None));

  assert_eq!(upper.clone().with_fallback_nested(lower.clone(), layer), DeploySetting::Given((Some(2), Some(9))));
  assert_eq!(DeploySetting::NotGiven.with_fallback_nested(lower.clone(), layer), lower);
  assert_eq!(upper.clone().with_fallback_nested(DeploySetting::NotGiven, layer), upper);
}
