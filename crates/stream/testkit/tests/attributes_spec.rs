// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/AttributesSpec.scala` (#1888).

extern crate fraktor_actor;

use std::any::Any;

use fraktor_stream_kernel::kernel::attributes::{
  Attribute, Attributes, DispatcherAttribute, InputBufferAttribute, MaxFixedBufferSizeAttribute, NameAttribute,
  SyncProcessingLimitAttribute,
};

#[derive(Debug, Clone, PartialEq, Eq)]
struct CustomAttr(u32);
impl Attribute for CustomAttr {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct UnsetMandatory;
impl Attribute for UnsetMandatory {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}

#[test]
fn most_specific_and_least_specific_lookup_order() {
  let attrs = Attributes::from_attribute(CustomAttr(1)).and_attribute(CustomAttr(2)).and_attribute(CustomAttr(3));
  assert_eq!(attrs.get::<CustomAttr>(), Some(&CustomAttr(3)));
  assert_eq!(attrs.get_first::<CustomAttr>(), Some(&CustomAttr(1)));
  assert_eq!(attrs.filtered::<CustomAttr>(), vec![&CustomAttr(3), &CustomAttr(2), &CustomAttr(1)]);
}

#[test]
fn mandatory_attribute_lookup_and_missing_error() {
  let defaults = Attributes::defaults();
  assert_eq!(defaults.mandatory_attribute::<InputBufferAttribute>().unwrap().initial(), 4);
  assert_eq!(defaults.mandatory_attribute::<InputBufferAttribute>().unwrap().max(), 16);
  assert_eq!(defaults.mandatory_attribute::<SyncProcessingLimitAttribute>().unwrap().limit(), 1000);
  assert_eq!(defaults.mandatory_attribute::<MaxFixedBufferSizeAttribute>().unwrap().size(), 1_000_000_000);
  assert!(defaults.mandatory_attribute::<UnsetMandatory>().is_err());
}

#[test]
fn name_lifted_joins_outermost_to_innermost() {
  let empty = Attributes::none();
  assert_eq!(empty.name_lifted(), None);
  let nested = Attributes::name("outer").and(&Attributes::name("mid")).and(&Attributes::name("inner"));
  assert_eq!(nested.name_lifted().as_deref(), Some("outer-mid-inner"));
}

#[test]
fn is_async_detects_async_boundary_or_dispatcher_only() {
  assert!(!Attributes::none().is_async());
  assert!(!Attributes::name("sync").is_async());
  assert!(Attributes::async_boundary().is_async());
  assert!(Attributes::dispatcher("custom-disp").is_async());
  assert!(Attributes::name("x").and(&Attributes::async_boundary()).is_async());
}

#[test]
fn stage_specific_attributes_win_over_outer_graph_attributes() {
  let outer = Attributes::dispatcher("outer-disp").and(&Attributes::input_buffer(8, 32).unwrap());
  let stage = Attributes::dispatcher("stage-disp");
  let effective = Attributes::defaults().and(&outer).and(&stage);
  assert_eq!(effective.get::<DispatcherAttribute>().unwrap().dispatcher(), "stage-disp");
  assert_eq!(effective.get::<InputBufferAttribute>().unwrap().max(), 32);
  assert_eq!(effective.get::<NameAttribute>(), None);
}
