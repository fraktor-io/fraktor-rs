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

use alloc::{boxed::Box, string::String, vec, vec::Vec};

use super::{super::junction::Partition, GraphDsl, GraphFragment, GraphStage, PartialGraph};
use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  error::StreamError,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  sync::{Arc, LockCell},
  traversal::{MaterializedTraversal, NotUsed},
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedDetails {
  name: Option<String>,
  dispatcher: Option<String>,
  cancellation: CancellationStrategy,
}

struct DetailObservingStage {
  seen: Arc<LockCell<Option<ObservedDetails>>>,
}

impl GraphStage for DetailObservingStage {
  type Mat = NotUsed;
  type Shape = ();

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
    let attrs = cx.inherited();
    let details = ObservedDetails {
      name: attrs.name_lifted(),
      dispatcher: attrs.get::<DispatcherAttribute>().map(|d| String::from(d.dispatcher())),
      cancellation: attrs.effective_cancellation_strategy(),
    };
    self.seen.with(|slot| *slot = Some(details));
    Ok((StageLogic::new(in_connections, out_connections), NotUsed))
  }
}

#[test]
fn from_partial_with_attributes_replaces_partial_attributes() {
  let seen = Arc::new(LockCell::new(None));
  let partial = PartialGraph::create({
    let seen = seen.clone();
    move |b| Ok(b.add_mat(DetailObservingStage { seen }))
  })
  .unwrap()
  .with_attributes(Attributes::dispatcher("old-disp").and(&Attributes::name("old")));

  let fragment = GraphFragment::from_partial(partial);
  assert_eq!(fragment.attributes().name_lifted().as_deref(), Some("old"));

  let replaced = fragment.with_attributes(
    Attributes::dispatcher("new-disp")
      .and(&Attributes::name("new"))
      .and(&Attributes::cancellation_strategy(CancellationStrategy::FailStage)),
  );
  let mut b = GraphDsl::new();
  let ((), mat) = replaced.add_to(&mut b).unwrap();
  let closed = b.build(mat).unwrap().named("closed").add_attributes(Attributes::dispatcher("closed-disp"));
  let _ = closed.materialize(&MaterializationEnv::empty()).unwrap();

  assert_eq!(
    seen.with(|slot| slot.clone()),
    Some(ObservedDetails {
      name: Some(String::from("closed-new")),
      dispatcher: Some(String::from("new-disp")),
      cancellation: CancellationStrategy::FailStage,
    }),
  );
}

struct VecSource(Vec<i32>);

impl GraphStage for VecSource {
  type Mat = NotUsed;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    struct Handler {
      items: Vec<i32>,
      index: usize,
    }
    impl OutHandler for Handler {
      fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        if let Some(&item) = self.items.get(self.index) {
          self.index += 1;
          cx.push(OutletId::new(0), item).map_err(StreamError::from_protocol)
        } else {
          cx.complete(OutletId::new(0));
          Ok(())
        }
      }
    }
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_out_handler(0, Box::new(Handler { items: self.0.clone(), index: 0 }));
    Ok((logic, NotUsed))
  }
}

struct CollectSink;

impl GraphStage for CollectSink {
  type Mat = Arc<LockCell<Vec<i32>>>;
  type Shape = Inlet<i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    struct Handler(Arc<LockCell<Vec<i32>>>);
    impl InHandler for Handler {
      fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        let item = cx.grab::<i32>(InletId::new(0))?;
        self.0.with(|buf| buf.push(item));
        cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
      }
    }
    let collected = Arc::new(LockCell::new(Vec::new()));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(Handler(collected.clone())));
    Ok((logic, collected))
  }
}

#[test]
fn partition_wrapped_in_from_stage_honors_inherited_supervision_strategy() {
  let partition = Partition::<i32>::try_new(2, |&x| {
    if x == 0 {
      Err(StreamError::from_message("bad-zero"))
    } else {
      Ok(i64::from(x.rem_euclid(2)))
    }
  })
  .unwrap();
  let frag = GraphFragment::from_stage(partition)
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));

  let mut b = GraphDsl::new();
  let src = b.add(VecSource(vec![1, 0, 2, 3]));
  let (part, part_mat) = frag.add_to(&mut b).unwrap();
  b.discard(part_mat).unwrap();
  let (s0, c0) = b.add_mat(CollectSink);
  let (s1, c1) = b.add_mat(CollectSink);
  b.connect(src, part.inlet()).unwrap();
  b.connect(part.out(0), s0).unwrap();
  b.connect(part.out(1), s1).unwrap();
  let both = b.combine(c0, c1, |a, b| (a, b)).unwrap();

  let (mut interp, (even, odd)) = b.build(both).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  interp.init();
  interp.execute(1_000);
  assert!(interp.is_completed());
  assert_eq!(even.with(|buf| buf.clone()), vec![2]);
  assert_eq!(odd.with(|buf| buf.clone()), vec![1, 3]);
}

#[test]
fn closed_graph_precedence_orders_defaults_inherited_and_stage_attributes() {
  let defaults = Attributes::name("mat")
    .and(&Attributes::dispatcher("mat-disp"))
    .and(&Attributes::cancellation_strategy(CancellationStrategy::FailStage));
  let env = MaterializationEnv::empty().with_defaults(defaults);

  let seen_inherited = Arc::new(LockCell::new(None));
  let mut b = GraphDsl::new();
  let frag = GraphFragment::from_stage(DetailObservingStage { seen: seen_inherited.clone() })
    .with_attributes(Attributes::name("stage"));
  let ((), mat) = frag.add_to(&mut b).unwrap();
  let closed = b.build(mat).unwrap().named("closed").add_attributes(Attributes::dispatcher("closed-disp"));
  let run =
    MaterializedTraversal::run(closed.traversal(), closed.attributes(), closed.root_attributes(), &env, None).unwrap();
  assert_eq!(
    run.islands[0].attributes.get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some("closed-disp"),
  );
  let _ = closed.materialize(&env).unwrap();

  assert_eq!(
    seen_inherited.with(|slot| slot.clone()),
    Some(ObservedDetails {
      name: Some(String::from("mat-closed-stage")),
      dispatcher: Some(String::from("closed-disp")),
      cancellation: CancellationStrategy::FailStage,
    }),
  );

  let seen_stage = Arc::new(LockCell::new(None));
  let mut b2 = GraphDsl::new();
  let frag2 = GraphFragment::from_stage(DetailObservingStage { seen: seen_stage.clone() })
    .with_attributes(Attributes::name("stage").and(&Attributes::dispatcher("stage-disp")));
  let ((), mat2) = frag2.add_to(&mut b2).unwrap();
  let closed2 = b2.build(mat2).unwrap().named("closed").add_attributes(Attributes::dispatcher("closed-disp"));
  let _ = closed2.materialize(&env).unwrap();

  assert_eq!(
    seen_stage.with(|slot| slot.clone()),
    Some(ObservedDetails {
      name: Some(String::from("mat-closed-stage")),
      dispatcher: Some(String::from("stage-disp")),
      cancellation: CancellationStrategy::FailStage,
    }),
  );
}
