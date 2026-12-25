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

//! Port of `stream-tests/.../MaterializerWithAttributesSpec.scala` (#1888).

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, InputBufferAttribute},
  stage::StageLogic,
  traversal::{MatValue, TraversalBuilder},
};

use crate::support::started_system_with_dispatchers;

#[test]
fn materializer_with_attributes_applies_default_attributes_to_streams() {
  let (_system, base) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &["custom-mat"]);
  let custom =
    base.with_attributes(Attributes::input_buffer(8, 32).unwrap().and(&Attributes::dispatcher("custom-mat")));

  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, |ins, outs, cx| {
    let attrs = cx.inherited();
    let buf = attrs.mandatory_attribute::<InputBufferAttribute>()?.max();
    let disp = attrs.mandatory_attribute::<DispatcherAttribute>()?.dispatcher().to_string();
    Ok((StageLogic::new(ins, outs), MatValue::new((buf, disp))))
  });
  b.complete().unwrap();

  let (buf, disp) =
    custom.materialize_traversal(&b.build_traversal().unwrap()).unwrap().downcast::<(u32, String)>().unwrap();
  assert_eq!(buf, 32);
  assert_eq!(disp, "custom-mat");
}

#[test]
fn stream_level_attributes_override_materializer_with_attributes() {
  let (_system, base) = started_system_with_dispatchers("MaterializerWithAttributesSpec", &["mat-disp", "stream-disp"]);
  let custom = base.with_attributes(Attributes::dispatcher("mat-disp"));
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, |ins, outs, cx| {
    let attrs = cx.inherited();
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    Ok((StageLogic::new(ins, outs), MatValue::new(disp)))
  });
  b.set_attributes(Attributes::dispatcher("stream-disp"));
  b.complete().unwrap();

  let disp = custom.materialize_traversal(&b.build_traversal().unwrap()).unwrap().downcast::<String>().unwrap();
  assert_eq!(disp, "stream-disp");
}
