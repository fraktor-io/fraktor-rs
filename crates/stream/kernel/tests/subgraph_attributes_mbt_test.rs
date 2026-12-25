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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/subgraph_attributes_contract.qnt` (#113).

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::{AsyncBoundaryAttribute, Attributes, DispatcherAttribute},
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl, GraphFragment, GraphStage, PartialGraph},
  stage::{CancellationStrategy, CreateContext, MaterializationEnv, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::supervision::SupervisionDirective;
use serde::Deserialize;
use support::{load, mismatch};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  WrapStage,
  WrapStageWithAttr,
  AttachFragmentAttrs,
  ReplaceViaFromPartial,
  EmbedInOuterFragment,
  BuildClosedWithAttrs,
  Materialize,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  phase: usize,
  stage_disp: usize,
  frag_disp: usize,
  outer_disp: usize,
  closed_disp: usize,
  frag_async: bool,
  outer_cancel_fail: bool,
  frag_supervision_resume: bool,
  replaced: bool,
  observed_disp: usize,
  observed_async: bool,
  observed_cancel_fail: bool,
  observed_supervision_resume: bool,
  observed_name_outer: usize,
  observed_name_inner: usize,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Snapshot {
  st: State,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ObservedAttrs {
  disp: usize,
  is_async: bool,
  cancel_fail: bool,
  supervision_resume: bool,
  name_outer: usize,
  name_inner: usize,
}

impl ObservedAttrs {
  fn of(attrs: &Attributes) -> Self {
    let (name_outer, name_inner) = name_tags(attrs.name_lifted().as_deref());
    Self {
      disp: disp_tag(attrs.get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher)),
      is_async: attrs.get::<AsyncBoundaryAttribute>().is_some(),
      cancel_fail: attrs.effective_cancellation_strategy() == CancellationStrategy::FailStage,
      supervision_resume: attrs.supervision_decider().decide(&StreamError::from_message("probe"))
        == SupervisionDirective::Resume,
      name_outer,
      name_inner,
    }
  }
}

struct ProbeStage {
  observed: Arc<Mutex<Option<ObservedAttrs>>>,
}

impl GraphStage for ProbeStage {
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
    *self.observed.lock().unwrap() = Some(ObservedAttrs::of(cx.inherited()));
    Ok((StageLogic::new(in_connections, out_connections), NotUsed))
  }
}

fn disp_tag(name: Option<&str>) -> usize {
  match name {
    | None => 0,
    | Some("stage") => 1,
    | Some("frag") => 2,
    | Some("replaced") => 3,
    | Some("outer") => 4,
    | Some("closed") => 5,
    | other => panic!("unexpected dispatcher name: {other:?}"),
  }
}

fn name_tag(part: &str) -> usize {
  match part {
    | "stage" => 1,
    | "frag" => 2,
    | "replaced" => 3,
    | "outer" => 4,
    | "closed" => 5,
    | other => panic!("unexpected name part: {other:?}"),
  }
}

fn name_tags(lifted: Option<&str>) -> (usize, usize) {
  let Some(text) = lifted else {
    return (0, 0);
  };
  let parts: Vec<&str> = text.split('-').collect();
  (name_tag(parts[0]), name_tag(parts[parts.len() - 1]))
}

struct Harness {
  observed: Arc<Mutex<Option<ObservedAttrs>>>,
  fragment: Option<GraphFragment<(), NotUsed>>,
  partial: Option<PartialGraph<(), NotUsed>>,
  closed: Option<ClosedGraph<NotUsed>>,
  state: State,
}

impl Harness {
  fn new() -> Self {
    Self { observed: Arc::new(Mutex::new(None)), fragment: None, partial: None, closed: None, state: State::default() }
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::WrapStage => {
        let stage = ProbeStage { observed: self.observed.clone() };
        self.fragment = Some(GraphFragment::from_stage(stage));
        self.partial = Some(
          PartialGraph::create({
            let observed = self.observed.clone();
            move |b| Ok(b.add_mat(ProbeStage { observed }))
          })
          .unwrap(),
        );
        self.state.phase = 1;
      },
      | Action::WrapStageWithAttr => {
        let observed = self.observed.clone();
        self.fragment = Some(GraphFragment::new(move |b| {
          Ok(b.add_mat_with_attributes(
            ProbeStage { observed },
            Attributes::dispatcher("stage").and(&Attributes::name("stage")),
          ))
        }));
        self.state.phase = 1;
        self.state.stage_disp = 1;
      },
      | Action::AttachFragmentAttrs => {
        let attrs = Attributes::dispatcher("frag")
          .and(&Attributes::name("frag"))
          .and(&Attributes::async_boundary())
          .and(&Attributes::supervision_strategy(SupervisionDecider::resuming()));
        let fragment = self.fragment.take().expect("fragment must exist before attachFragmentAttrs");
        let fragment = fragment.with_attributes(attrs.clone());
        let attached = ObservedAttrs::of(fragment.attributes());
        self.fragment = Some(fragment);
        self.partial = self.partial.take().map(|p| p.with_attributes(attrs));
        // The replacement run continues from the partial graph, so it must carry the same attributes.
        let partial_attached = self.partial.as_ref().map(|p| ObservedAttrs::of(p.attributes()));
        assert!(
          partial_attached.as_ref().is_none_or(|observed| *observed == attached),
          "partial graph attributes {partial_attached:?} differ from fragment attributes {attached:?}"
        );
        self.state.phase = 2;
        self.state.frag_disp = attached.disp;
        self.state.frag_async = attached.is_async;
        self.state.frag_supervision_resume = attached.supervision_resume;
      },
      | Action::ReplaceViaFromPartial => {
        let partial = self.partial.take().expect("partial must exist before replaceViaFromPartial");
        let frag = GraphFragment::from_partial(partial).with_attributes(
          Attributes::dispatcher("replaced")
            .and(&Attributes::name("replaced"))
            .and(&Attributes::supervision_strategy(SupervisionDecider::resuming())),
        );
        let replaced = ObservedAttrs::of(frag.attributes());
        self.state.frag_disp = replaced.disp;
        self.state.frag_async = replaced.is_async;
        self.state.frag_supervision_resume = replaced.supervision_resume;
        self.state.replaced = true;
        self.fragment = Some(frag);
      },
      | Action::EmbedInOuterFragment => {
        let inner = self.fragment.take().expect("inner fragment must exist");
        let outer = GraphFragment::new(move |b| inner.add_to(b)).with_attributes(
          Attributes::dispatcher("outer")
            .and(&Attributes::name("outer"))
            .and(&Attributes::cancellation_strategy(CancellationStrategy::FailStage)),
        );
        let embedded = ObservedAttrs::of(outer.attributes());
        self.fragment = Some(outer);
        self.state.phase = 3;
        self.state.outer_disp = embedded.disp;
        self.state.outer_cancel_fail = embedded.cancel_fail;
      },
      | Action::BuildClosedWithAttrs => {
        let frag = self.fragment.take().expect("fragment must exist before buildClosedWithAttrs");
        let mut b = GraphDsl::new();
        let ((), mat) = frag.add_to(&mut b).unwrap();
        let closed =
          b.build(mat).unwrap().with_attributes(Attributes::dispatcher("closed").and(&Attributes::name("closed")));
        self.state.phase = 4;
        self.state.closed_disp = ObservedAttrs::of(closed.attributes()).disp;
        self.closed = Some(closed);
      },
      | Action::Materialize => {
        let closed = self.closed.as_ref().expect("closed graph must exist before materialize");
        let _ = closed.materialize(&MaterializationEnv::empty()).unwrap();
        let obs = self.observed.lock().unwrap().clone().expect("stage must observe inherited attributes");
        self.state.phase = 5;
        self.state.observed_disp = obs.disp;
        self.state.observed_async = obs.is_async;
        self.state.observed_cancel_fail = obs.cancel_fail;
        self.state.observed_supervision_resume = obs.supervision_resume;
        self.state.observed_name_outer = obs.name_outer;
        self.state.observed_name_inner = obs.name_inner;
      },
    }
    Snapshot { st: self.state.clone() }
  }
}

#[test]
fn subgraph_attributes_runs_replay() {
  for (run, rows) in load(include_str!("subgraph_attributes_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn subgraph_attributes_rejects_broken_modes() {
  let drop_traces = load(include_str!("subgraph_attributes_drop_subgraph_propagation_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&drop_traces["fromStageNestedInheritanceTest"], |a| harness.apply(a))
    .expect("dropped subgraph propagation must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.observed_cancel_fail), (5, Action::Materialize, true));
  assert!(!diff.expected.st.observed_cancel_fail);

  let outer_traces = load(include_str!("subgraph_attributes_outer_overrides_inner_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&outer_traces["fromStageNestedInheritanceTest"], |a| harness.apply(a))
    .expect("outer overriding inner must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.observed_disp), (5, Action::Materialize, 2));
  assert_eq!(diff.expected.st.observed_disp, 5);

  let accessor_traces = load(include_str!("subgraph_attributes_with_attributes_keeps_old_attr_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&accessor_traces["fromPartialReplaceAttributesTest"], |a| harness.apply(a))
    .expect("with_attributes keeping old attributes must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.frag_disp), (3, Action::ReplaceViaFromPartial, 3));
  assert_eq!(diff.expected.st.frag_disp, 2);

  let retained_traces = load(include_str!("subgraph_attributes_from_partial_retains_partial_attrs_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&retained_traces["fromPartialReplaceAttributesTest"], |a| harness.apply(a))
    .expect("from_partial retaining partial attributes must diverge");
  let actual = &diff.actual.st;
  let expected = &diff.expected.st;
  assert_eq!((diff.step, diff.action), (5, Action::Materialize));
  assert_eq!((actual.frag_disp, actual.frag_async), (expected.frag_disp, expected.frag_async));
  assert_eq!((actual.observed_disp, actual.observed_async, actual.observed_name_inner), (3, false, 3));
  assert_eq!((expected.observed_disp, expected.observed_async, expected.observed_name_inner), (2, true, 2));

  let supervision_traces = load(include_str!("subgraph_attributes_drop_inherited_supervision_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&supervision_traces["fromStageNestedInheritanceTest"], |a| harness.apply(a))
    .expect("dropped inherited supervision must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.observed_supervision_resume), (5, Action::Materialize, true));
  assert!(!diff.expected.st.observed_supervision_resume);

  let back_traces = load(include_str!("subgraph_attributes_lookup_prefers_back_traces.json"));
  let mut harness = Harness::new();
  let diff = mismatch(&back_traces["fromStageNestedInheritanceTest"], |a| harness.apply(a))
    .expect("a lookup preferring the outer layers must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.st.observed_disp), (5, Action::Materialize, 2));
  assert_eq!(diff.expected.st.observed_disp, 5);
}
