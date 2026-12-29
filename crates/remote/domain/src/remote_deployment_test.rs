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

use super::{wire_config_eq, ArgumentLayout, DeploymentAdmission};

#[test]
fn identical_config_roots_need_no_encoding() {
  assert!(wire_config_eq(&"invalid", &"invalid", |_| -> Result<&[u8], ()> { panic!("unexpected encoding") }));
}

#[test]
fn distinct_roots_need_the_same_successful_encoding() {
  let number = ("a = 2", Ok(b"{\"a\":2}".as_slice()));
  let decimal = ("a = 2.0", number.1);
  let text = ("a = \"2\"", Ok(b"{\"a\":\"2\"}".as_slice()));
  let invalid = ("invalid number x", Err(()));
  let other_invalid = ("invalid number y", Err(()));
  for (left, right, equal) in
    [(number, decimal, true), (number, text, false), (number, invalid, false), (invalid, other_invalid, false)]
  {
    assert_eq!(wire_config_eq(&left, &right, |root| root.1), equal);
    assert_eq!(wire_config_eq(&right, &left, |root| root.1), equal);
  }
}

#[test]
fn a_registered_class_is_refused_only_by_an_enabled_list_without_it() {
  for (is_enabled, is_listed) in [(false, false), (false, true), (true, true)] {
    assert_eq!(DeploymentAdmission::decide(true, is_enabled, is_listed), DeploymentAdmission::Admitted);
  }
  assert_eq!(DeploymentAdmission::decide(true, true, false), DeploymentAdmission::NotAllowed);
}

#[test]
fn a_missing_class_is_missing_whatever_the_list_says() {
  for (is_enabled, is_listed) in [(false, false), (false, true), (true, false), (true, true)] {
    assert_eq!(DeploymentAdmission::decide(false, is_enabled, is_listed), DeploymentAdmission::NotRegistered);
  }
}

#[test]
fn the_layout_follows_from_the_lengths() {
  assert_eq!(ArgumentLayout::of(2, 2, 2, 2), ArgumentLayout::SerializerIds);
  assert_eq!(ArgumentLayout::of(2, 2, 0, 0), ArgumentLayout::ClassNames);
  assert_eq!(ArgumentLayout::of(0, 0, 0, 0), ArgumentLayout::ClassNames);
  // The flags count only beside serializer ids.
  assert_eq!(ArgumentLayout::of(1, 1, 0, 3), ArgumentLayout::ClassNames);
  for (args, manifests, serializer_ids, has_manifest) in
    [(1, 1, 2, 1), (2, 1, 1, 1), (1, 2, 1, 1), (1, 1, 1, 2), (1, 2, 0, 0), (0, 0, 1, 1), (usize::MAX, 0, 0, 0)]
  {
    assert_eq!(ArgumentLayout::of(args, manifests, serializer_ids, has_manifest), ArgumentLayout::Uneven);
  }
}
