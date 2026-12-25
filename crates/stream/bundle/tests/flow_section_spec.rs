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

//! Port of `stream-tests/.../scaladsl/FlowSectionSpec.scala` (#1888).

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  stage::StageLogic,
  traversal::{MatValue, TraversalBuilder},
};

use crate::support::started_system_with_dispatchers;

#[test]
fn nested_sections_isolate_dispatcher_and_name_scopes() {
  let (_system, mat) = started_system_with_dispatchers("FlowSectionSpec", &["inner-disp", "outer-disp"]);

  let mut inner = TraversalBuilder::linear();
  inner.push_atomic(1, 0, 1, |ins, outs, cx| {
    let attrs = cx.inherited();
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    let name = attrs.name_lifted().unwrap_or_default();
    Ok((StageLogic::new(ins, outs), MatValue::new((disp, name))))
  });
  inner.set_attributes(Attributes::dispatcher("inner-disp").and(&Attributes::name("inner")));

  let mut outer = TraversalBuilder::linear();
  outer.import_steps(inner);
  outer.push_atomic(2, 1, 0, |ins, outs, cx| {
    let attrs = cx.inherited();
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    let name = attrs.name_lifted().unwrap_or_default();
    Ok((StageLogic::new(ins, outs), MatValue::new((disp, name))))
  });
  outer.add_keep_both();
  outer.set_attributes(Attributes::dispatcher("outer-disp").and(&Attributes::name("outer")));
  outer.complete().unwrap();

  let (left, right) =
    mat.materialize_traversal(&outer.build_traversal().unwrap()).unwrap().downcast::<(MatValue, MatValue)>().unwrap();
  assert_eq!(left.downcast::<(String, String)>().unwrap(), (String::from("inner-disp"), String::from("outer-inner")));
  assert_eq!(right.downcast::<(String, String)>().unwrap(), (String::from("outer-disp"), String::from("outer")));
}
