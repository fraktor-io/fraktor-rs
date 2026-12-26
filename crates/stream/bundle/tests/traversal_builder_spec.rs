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

//! Port of `stream-tests/.../impl/TraversalBuilderSpec.scala` (#1888).

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  traversal::{MatValue, NotUsed, Traversal, TraversalBuilder, TraversalBuilderError, TraversalStep},
};

use crate::support::{idle_stage, started_system, started_system_with_dispatchers};

#[test]
fn rejects_traversal_while_output_ports_remain_unwired() {
  let mut b = TraversalBuilder::new(2);
  assert_eq!(b.unwired_outs(), 2);
  let refused = |count| Some(TraversalBuilderError::UnwiredOutputs { count });
  assert_eq!(b.complete().unwrap_err().downcast_ref().copied(), refused(2));
  assert_eq!(b.build_traversal().unwrap_err().downcast_ref().copied(), refused(2));
  b.wire_out(0, 1).unwrap();
  assert_eq!(b.unwired_outs(), 1);
  assert_eq!(b.complete().unwrap_err().downcast_ref().copied(), refused(1));
  b.wire_out(1, 2).unwrap();
  assert_eq!(b.unwired_outs(), 0);
  b.push_atomic(1, 0, 0, idle_stage(NotUsed));
  assert_eq!(b.build_traversal().unwrap_err().downcast_ref(), Some(&TraversalBuilderError::Incomplete));
  b.complete().unwrap();
  assert!(b.build_traversal().is_ok());
}

#[test]
fn composite_import_and_nested_async_islands() {
  let (_system, mat) = started_system_with_dispatchers("TraversalBuilderSpec", &["child-island"]);
  let mut inner = TraversalBuilder::atomic(1, 0, 1, idle_stage(42u32));
  inner.set_attributes(Attributes::dispatcher("child-island"));

  let mut outer = TraversalBuilder::new(0);
  outer.import_steps(inner);
  assert_eq!(outer.unwired_outs(), 1);
  outer.wire_out(0, 0).unwrap();
  outer.push_atomic(2, 1, 0, idle_stage(99u32));
  outer.add_keep_both();
  outer.set_attributes(Attributes::async_boundary());
  outer.complete().unwrap();

  let t = outer.build_traversal().unwrap();
  assert!(matches!(t.steps()[0], TraversalStep::PushAttributes(_)));
  assert!(matches!(t.steps()[1], TraversalStep::EnterIsland(_)));
  let (l, r) = mat.materialize_traversal(&t).unwrap().downcast::<(MatValue, MatValue)>().unwrap();
  assert_eq!(l.downcast::<u32>().unwrap(), 42);
  assert_eq!(r.downcast::<u32>().unwrap(), 99);
}

#[test]
fn empty_traversal_produces_not_used() {
  let (_system, mat) = started_system("TraversalBuilderSpec");
  let res = mat.materialize_traversal(&Traversal::empty()).unwrap();
  assert_eq!(res.downcast::<NotUsed>().unwrap(), NotUsed);
}
