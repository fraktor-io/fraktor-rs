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

//! Replays Quint attribute scopes through `Attributes` and `Flow::from_materializer`.

mod support {
  mod stream_mbt;
  mod test_time;

  pub(super) use stream_mbt::{load, mismatch};
  pub(super) use test_time::TestTime;
}

use std::{
  any::Any,
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attribute, Attributes, DispatcherAttribute, InputBufferAttribute},
  boundary::CancellingSubscriber,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  operators::basic_sources_sinks::SinkValue,
  stage::StageLogic,
  stage_actor::StreamSupervisor,
  traversal::{Keep, MatValue, TraversalBuilder},
};
use serde::Deserialize;
use support::{load, mismatch, TestTime};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  PushGraphAttributes,
  PushGraphAsyncBoundaryOnly,
  PushStageAttributes,
  FromMaterializerMerge,
  PopAttributes,
  QueryMissingMandatory,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  stack_depth: usize,
  resolved_most_disp: i32,
  resolved_least_disp: i32,
  resolved_mandatory_buf: i32,
  mandatory_missing_error: bool,
  name_first: i32,
  name_second: i32,
  section_is_async: bool,
}

#[derive(Debug)]
struct MissingMandatoryAttr;

impl Attribute for MissingMandatoryAttr {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}

struct Scope {
  local: Attributes,
  explicit: Attributes,
  effective: Attributes,
}

struct Harness {
  scopes: Vec<Scope>,
  materializer: StreamMaterializer,
  _system: ActorSystem,
  mandatory_missing_error: bool,
}

/// The value of a `fromMaterializer` flow, which its island completes.
fn settled<M: Clone>(value: &SinkValue<M>) -> M {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while !value.is_completed() && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  value.value().expect("the island completes the value").expect("the factory succeeds")
}

impl Harness {
  fn new() -> Self {
    let executor = ChannelBoundary::new().default_dispatcher_executor_factory().expect("default executor");
    let dispatchers = [DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID, "graph-disp", "stage-disp", "inner-from-mat"]
      .into_iter()
      .fold(Dispatchers::with_defaults(), |table, id| table.with_executor(id, executor.clone(), Throughput::new(5)));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let system = ActorSystem::with_setup("AttributesResolution", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let root = Scope {
      local: Attributes::none(),
      explicit: Attributes::none(),
      effective: materializer.default_attributes().clone(),
    };
    Self { materializer, _system: system, scopes: vec![root], mandatory_missing_error: false }
  }

  fn scope(&self) -> &Scope {
    self.scopes.last().expect("root attribute scope")
  }

  fn push(&mut self, attributes: Attributes) {
    let parent = self.scope();
    let explicit = parent.explicit.and(&attributes);
    let effective = parent.effective.and(&attributes);
    self.scopes.push(Scope { local: attributes, explicit, effective });
  }

  fn push_materialized_flow_scope(&mut self) {
    let inner = Attributes::dispatcher("inner-from-mat");
    let explicit = self.scope().explicit.and(&inner);
    let local = inner.clone();
    let flow = Flow::<i32, i32, _>::from_materializer(move |_, _| {
      let capture = Flow::<i32, i32, _>::from_materializer(|_, inherited| {
        let inherited = inherited.clone();
        Ok(Flow::from_function(|x| x).map_materialized_value(move |_| inherited.clone()))
      });
      Ok(capture.with_attributes(inner.clone()))
    });
    let outer = Source::<i32>::failed(StreamError::from_message("attribute probe"))
      .via_mat(flow, Keep::right)
      .to(Sink::from_subscriber(Arc::new(CancellingSubscriber::new())))
      .add_attributes(self.scope().explicit.clone())
      .run(&self.materializer)
      .expect("materialize fromMaterializer");
    let effective = settled(&settled(&outer));
    self.scopes.push(Scope { local, explicit, effective });
  }

  fn pop(&mut self) {
    assert!(self.scopes.len() > 1, "cannot pop the root scope");
    let popped = self.scopes.pop().expect("scope to pop");
    let parent = self.scopes.last_mut().expect("parent attribute scope");

    // Capture the attributes of the first atomic stage after the child's PopAttributes.
    let mut child = TraversalBuilder::linear();
    child.set_attributes(popped.local);
    let mut traversal = TraversalBuilder::linear();
    traversal.import_steps(child);
    traversal
      .push_atomic(1, 0, 0, |ins, outs, cx| Ok((StageLogic::new(ins, outs), MatValue::new(cx.inherited().clone()))));
    traversal.set_attributes(parent.explicit.clone());
    traversal.complete().expect("complete attribute probe");
    let traversal = traversal.build_traversal().expect("build attribute probe");
    let observed = self.materializer.materialize_traversal(&traversal).expect("materialize attribute probe");
    parent.effective = observed.downcast::<Attributes>().expect("attributes captured after pop");
  }

  fn apply(&mut self, action: Action) -> State {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::PushGraphAttributes => self.push(
        Attributes::dispatcher("graph-disp")
          .and(&Attributes::input_buffer(8, 32).unwrap())
          .and(&Attributes::name("outer")),
      ),
      | Action::PushGraphAsyncBoundaryOnly => self.push(Attributes::async_boundary()),
      | Action::PushStageAttributes => self.push(
        Attributes::dispatcher("stage-disp")
          .and(&Attributes::input_buffer(16, 64).unwrap())
          .and(&Attributes::name("inner")),
      ),
      | Action::FromMaterializerMerge => self.push_materialized_flow_scope(),
      | Action::PopAttributes => self.pop(),
      | Action::QueryMissingMandatory => {
        self.mandatory_missing_error = self.scope().effective.mandatory_attribute::<MissingMandatoryAttr>().is_err();
      },
    }
    self.observe()
  }

  fn observe(&self) -> State {
    let scope = self.scope();
    let effective = &scope.effective;
    // `fromMaterializer` names its own stage (`DefaultAttributes`, `SetupStage.scala:41`); the spec names the scopes.
    let names = effective.name_lifted().unwrap_or_default();
    let scopes: Vec<_> = names.split('-').filter(|name| !["", "setup"].contains(name)).collect();
    let (name_first, name_second) = match scopes.as_slice() {
      | [] => (0, 0),
      | ["outer"] => (2, 0),
      | ["inner"] => (3, 0),
      | ["outer", "inner"] => (2, 3),
      | ["inner", "outer"] => (3, 2),
      | other => panic!("unexpected lifted name: {other:?}"),
    };
    let max_buffer = effective.mandatory_attribute::<InputBufferAttribute>().map_or(0, InputBufferAttribute::max);
    State {
      stack_depth: self.scopes.len() - 1,
      resolved_most_disp: dispatcher_id(effective.get()),
      resolved_least_disp: dispatcher_id(effective.get_first()),
      resolved_mandatory_buf: match max_buffer {
        | 0 => 0,
        | 16 => 1,
        | 32 => 2,
        | 64 => 3,
        | other => panic!("unexpected mandatory max buffer: {other}"),
      },
      mandatory_missing_error: self.mandatory_missing_error,
      name_first,
      name_second,
      section_is_async: scope.explicit.is_async(),
    }
  }
}

fn dispatcher_id(attribute: Option<&DispatcherAttribute>) -> i32 {
  match attribute.map(DispatcherAttribute::dispatcher) {
    | None => 0,
    | Some(DispatcherAttribute::DEFAULT_DISPATCHER) => 1,
    | Some("graph-disp") => 2,
    | Some("stage-disp") => 3,
    | Some("inner-from-mat") => 4,
    | other => panic!("unexpected dispatcher: {other:?}"),
  }
}

#[test]
fn attributes_resolution_runs_replay() {
  for (run, rows) in load(include_str!("attributes_resolution_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn attributes_resolution_rejects_broken_modes() {
  let traces = load(include_str!("attributes_resolution_outer_overrides_inner_traces.json"));
  let rows = &traces["nestedScopePushPopAndFromMaterializerTest"];
  let mut harness = Harness::new();
  let diff = mismatch(rows, |action| harness.apply(action)).expect("outer dispatcher precedence must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.resolved_most_disp), (3, Action::FromMaterializerMerge, 4));
  assert_eq!(diff.expected, State { resolved_most_disp: 3, ..diff.actual });
}
