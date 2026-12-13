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
use alloc::vec::Vec;

use super::LogMarker;
use crate::kernel::actor::logging::{Mdc, MdcValue};

#[test]
fn a_marker_has_a_name_and_properties() {
  let mut properties = Mdc::new();
  properties.insert(String::from("p2"), MdcValue::from("B"));
  properties.insert(String::from("p1"), MdcValue::from(1_i32));
  let marker = LogMarker::with_properties("testMarker", properties);

  assert_eq!(marker.name(), "testMarker");
  assert_eq!(marker.properties().get("p1"), Some(&MdcValue::from(1_i32)));
  assert_eq!(marker.properties().get("p2"), Some(&MdcValue::from("B")));
  assert_eq!(marker.properties().get("p3"), None);
  assert_eq!(marker.properties().keys().map(String::as_str).collect::<Vec<_>>(), ["p1", "p2"]);
}

#[test]
fn the_security_marker_is_named_security_without_properties() {
  assert_eq!(LogMarker::security().name(), "SECURITY");
  assert!(LogMarker::security().properties().is_empty());
  assert_eq!(LogMarker::security(), LogMarker::new("SECURITY"));
}
