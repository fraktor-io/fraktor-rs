// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::vec::Vec;

use super::{GraphDsl, GraphFragment, GraphStage};
use crate::kernel::{
  error::StreamError,
  stage::{CreateContext, MaterializationEnv, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

struct ObservingStage {
  seen: Arc<LockCell<Option<bool>>>,
}

impl GraphStage for ObservingStage {
  type Shape = ();
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _stage: usize) -> Self::Shape {}

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let is_async = cx.inherited().is_async();
    self.seen.with(|slot| *slot = Some(is_async));
    Ok((StageLogic::new(in_connections, out_connections), NotUsed))
  }
}

fn observing_fragment(seen: &Arc<LockCell<Option<bool>>>) -> GraphFragment<(), NotUsed> {
  GraphFragment::from_stage(ObservingStage { seen: seen.clone() })
}

#[test]
fn nested_fragment_inherits_the_enclosing_attributes() {
  let seen = Arc::new(LockCell::new(None));
  let inner = observing_fragment(&seen);
  let outer = GraphFragment::new(move |builder| inner.add_to(builder)).async_boundary();

  let mut builder = GraphDsl::new();
  let ((), mat) = outer.add_to(&mut builder).unwrap();
  let closed = builder.build(mat).unwrap();
  let _ = closed.materialize(&MaterializationEnv::empty()).unwrap();

  assert_eq!(seen.with(|slot| *slot), Some(true));
}

#[test]
fn a_fragment_installed_on_its_own_inherits_nothing() {
  let seen = Arc::new(LockCell::new(None));

  let mut builder = GraphDsl::new();
  let ((), mat) = observing_fragment(&seen).add_to(&mut builder).unwrap();
  let closed = builder.build(mat).unwrap();
  let _ = closed.materialize(&MaterializationEnv::empty()).unwrap();

  assert_eq!(seen.with(|slot| *slot), Some(false));
}
