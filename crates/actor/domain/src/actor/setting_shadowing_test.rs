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

use super::SettingShadowing;
use crate::actor::SettingShape::{self, Object, Value};

#[test]
fn only_two_objects_are_merged_and_an_unheld_key_hides_nothing() {
  let cases = [
    (None, Value, SettingShadowing::Visible),
    (None, Object, SettingShadowing::Visible),
    (Some(Value), Value, SettingShadowing::Hidden),
    (Some(Value), Object, SettingShadowing::Hidden),
    (Some(Object), Value, SettingShadowing::Hidden),
    (Some(Object), Object, SettingShadowing::Merged),
  ];
  for (preferred, fallback, expected) in cases {
    assert_eq!(SettingShadowing::decide(preferred, fallback), expected, "{preferred:?} over {fallback:?}");
  }
}

#[test]
fn a_key_on_a_path_holds_a_value_only_at_the_end() {
  assert_eq!(SettingShape::on_path(true, false), Value);
  assert_eq!(SettingShape::on_path(true, true), Object);
  assert_eq!(SettingShape::on_path(false, false), Object);
  assert_eq!(SettingShape::on_path(false, true), Object);
}
