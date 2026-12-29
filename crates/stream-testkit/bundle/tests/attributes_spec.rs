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
//!
//! `Attributes::name` stands for `Attributes.name`, and a system of the spec names its threads
//! `<system>-<dispatcher>-<n>`, as Pekko does.

extern crate fraktor_actor;

use std::{any::Any, thread};

use fraktor_actor_kernel::kernel::{
  actor::dispatch_settings::DispatchSettings, dispatch::DEFAULT_BLOCKING_IO_DISPATCHER_ID,
};
use fraktor_stream_kernel::kernel::{
  attributes::{
    Attribute, Attributes, DispatcherAttribute, InputBufferAttribute, MaxFixedBufferSizeAttribute, NameAttribute,
    SyncProcessingLimitAttribute,
  },
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{Detacher, GraphFragment},
  shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  traversal::{Keep, NotUsed},
};

use super::{
  stage_blueprint::{await_result, head, StageBlueprint},
  stream_system::StreamSystem,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SYSTEM: &str = "AttributesSpec";
const MY_DISPATCHER: &str = "my-dispatcher";

type AttributesSource = GraphFragment<Outlet<i32>, Attributes>;
type AttributesSink = GraphFragment<Inlet<i32>, Attributes>;

/// The handler of the stages of the spec: passes elements on, and a source or sink has only one side.
struct PassOn;

impl InHandler for PassOn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: i32 = cx.grab(IN)?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }
}

impl OutHandler for PassOn {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Discard;

impl InHandler for Discard {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _element: i32 = cx.grab(IN)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

/// `AttributesSource` (`AttributesSpec.scala:37-53`).
fn attributes_source(initial: Attributes) -> AttributesSource {
  let stage = StageBlueprint::new(
    (0, 1),
    |stage| Outlet::new(stage, 0),
    |ins, outs, cx| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_out_handler(0, Box::new(Silent));
      Ok((logic, cx.inherited().clone()))
    },
  );
  GraphFragment::from_stage(stage.with_initial_attributes(initial))
}

/// `AttributesFlow` (`AttributesSpec.scala:55-75`).
fn attributes_flow(initial: Attributes) -> Flow<i32, i32, Attributes> {
  let stage = StageBlueprint::new(
    (1, 1),
    |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
    |ins, outs, cx| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_in_handler(0, Box::new(PassOn));
      logic.set_out_handler(0, Box::new(PassOn));
      Ok((logic, cx.inherited().clone()))
    },
  );
  Flow::from_graph(GraphFragment::from_stage(stage.with_initial_attributes(initial)))
}

/// `AttributesSink` (`AttributesSpec.scala:77-100`).
fn attributes_sink(initial: Attributes) -> AttributesSink {
  let stage = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    |ins, outs, cx| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
      logic.set_in_handler(0, Box::new(Discard));
      Ok((logic, cx.inherited().clone()))
    },
  );
  GraphFragment::from_stage(stage.with_initial_attributes(initial))
}

struct SnitchThreadName;

impl OutHandler for SnitchThreadName {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let name = thread::current().name().unwrap_or_default().to_owned();
    cx.push(OUT, name).map_err(StreamError::from_protocol)?;
    cx.complete_stage();
    Ok(())
  }
}

/// `ThreadNameSnitchingStage` (`AttributesSpec.scala:102-118`).
fn thread_name_snitching_stage(initial: Attributes) -> GraphFragment<Outlet<String>, ()> {
  let stage = StageBlueprint::new(
    (0, 1),
    |stage| Outlet::new(stage, 0),
    |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_out_handler(0, Box::new(SnitchThreadName));
      Ok((logic, ()))
    },
  );
  GraphFragment::from_stage(stage.with_initial_attributes(initial))
}

/// `Source.fromGraph(new ThreadNameSnitchingStage(ActorAttributes.IODispatcher.dispatcher))`.
fn snitch_on_io_dispatcher() -> Source<String, ()> {
  Source::from_graph(thread_name_snitching_stage(Attributes::io_dispatcher()))
}

/// `WhateverAttribute` (`AttributesSpec.scala:120-121`).
#[derive(Debug, Clone, PartialEq, Eq)]
struct WhateverAttribute(&'static str);

impl Attribute for WhateverAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

fn whatever_attribute(label: &'static str) -> Attributes {
  Attributes::from_attribute(WhateverAttribute(label))
}

fn name(name: &str) -> Attributes {
  Attributes::name(name)
}

fn identity<T: Send + 'static>() -> Flow<T, T, NotUsed> {
  Flow::from_function(|element| element)
}

/// The system of the spec with `my-dispatcher` (`AttributesSpec.scala:124-149`).
fn start() -> StreamSystem {
  StreamSystem::named(SYSTEM, &[MY_DISPATCHER], DispatchSettings::new())
}

/// `attributes.get[Name]` and `attributes.getFirst[Name]`.
#[track_caller]
fn assert_names(attributes: &Attributes, most_specific: &str, least_specific: &str) {
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some(most_specific));
  assert_eq!(attributes.get_first::<NameAttribute>().map(NameAttribute::name), Some(least_specific));
}

/// `source.toMat(Sink.head)(Keep.left).run()`.
fn materialize(source: Source<i32, Attributes>) -> Attributes {
  source.to_mat(head(), Keep::left).run(&start()).expect("the stream runs")
}

/// The name of the thread that runs the stage, which has to start with `<system>-<dispatcher>`.
#[track_caller]
fn assert_runs_on(system: &StreamSystem, source: &Source<String, ()>, prefix: &str) {
  let thread_name = await_result(&source.run_with(&head(), system).expect("the stream runs"));
  assert!(thread_name.starts_with(prefix), "{thread_name} does not start with {prefix}");
}

fn on_my_dispatcher() -> String {
  format!("{SYSTEM}-{MY_DISPATCHER}")
}

fn on_io_dispatcher() -> String {
  format!("{SYSTEM}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}")
}

/// The value that the first three cases share (`AttributesSpec.scala:153`).
fn an_attributes_instance() -> Attributes {
  name("a").and(&name("b")).and(&Attributes::input_buffer(1, 2).expect("a valid buffer"))
}

/// `AttributesSpec.scala:155-158`.
#[test]
fn give_access_to_the_least_specific_attribute() {
  assert_eq!(an_attributes_instance().get_first::<NameAttribute>().map(NameAttribute::name), Some("a"));
}

/// `AttributesSpec.scala:160-163`.
#[test]
fn give_access_to_the_most_specific_attribute_value() {
  assert_eq!(an_attributes_instance().get::<NameAttribute>().map(NameAttribute::name), Some("b"));
}

/// `AttributesSpec.scala:165-169`.
#[test]
fn return_a_mandatory_value_without_allocating_a_some() {
  let attributes = Attributes::input_buffer(2, 2).expect("a valid buffer");
  let buffer = attributes.mandatory_attribute::<InputBufferAttribute>().expect("a mandatory attribute");
  assert_eq!((buffer.initial(), buffer.max()), (2, 2));
}

/// `AttributesSpec.scala:175-190`.
#[test]
fn be_appended_with_add_attributes() {
  let attributes = materialize(Source::from_graph(
    attributes_source(Attributes::none())
      .add_attributes(name("new-name"))
      .add_attributes(name("re-added"))
      .add_attributes(whatever_attribute("other-thing")),
  ));
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some("re-added"));
  assert_eq!(attributes.get::<WhateverAttribute>(), Some(&WhateverAttribute("other-thing")));
}

/// `AttributesSpec.scala:192-207`.
#[test]
fn be_replaced_with_attributes_directly_on_a_stage() {
  let attributes = materialize(Source::from_graph(
    attributes_source(Attributes::none())
      .with_attributes(name("new-name").and(&whatever_attribute("other-thing")))
      .with_attributes(name("re-added")),
  ));
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some("re-added"));
  assert_eq!(attributes.get::<WhateverAttribute>(), None);
}

/// `AttributesSpec.scala:209-218`.
#[test]
fn be_overridable_on_a_module_basis() {
  let attributes =
    materialize(Source::from_graph(attributes_source(Attributes::none()).with_attributes(name("new-name"))));
  assert_eq!(attributes.get::<NameAttribute>().map(NameAttribute::name), Some("new-name"));
}

/// `AttributesSpec.scala:220-233`.
#[test]
fn keep_the_outermost_attribute_as_the_least_specific() {
  let source = Source::from_graph(attributes_source(name("original-name")));
  assert_names(
    &materialize(source.via(identity()).add_attributes(name("whole-graph"))),
    "original-name",
    "whole-graph",
  );
}

/// `AttributesSpec.scala:238-251`.
#[test]
fn make_the_attributes_on_a_source_from_a_single_stage_behave_the_same_as_the_stage_itself() {
  let stage = attributes_source(name("original-name").and(&whatever_attribute("whatever")));
  assert_names(&materialize(Source::from_graph(stage.with_attributes(name("new-name")))), "new-name", "new-name");
}

/// `AttributesSpec.scala:253-271`.
#[test]
fn make_the_attributes_on_source_from_graph_behave_the_same_as_the_stage_itself() {
  let attributes = Source::from_graph(attributes_source(name("original-name")))
    .with_attributes(name("replaced"))
    .to_mat(head(), Keep::left)
    .with_attributes(name("whole-graph"))
    .run(&start())
    .expect("the stream runs");
  assert_names(&attributes, "replaced", "whole-graph");
  assert_eq!(attributes.get::<WhateverAttribute>(), None);
  assert_eq!(attributes.get_first::<WhateverAttribute>(), None);
}

/// `AttributesSpec.scala:273-287`.
#[test]
fn not_replace_stage_specific_attributes_with_attributes_on_surrounding_composite_source() {
  let source = Source::from_graph(attributes_source(name("original-name")));
  let composite = source.via(identity()).add_attributes(name("composite-graph"));
  assert_names(&materialize(composite), "original-name", "composite-graph");
}

/// `AttributesSpec.scala:289-305`.
#[test]
fn make_the_attributes_on_sink_from_graph_behave_the_same_as_the_stage_itself() {
  let sink = Sink::from_graph(attributes_sink(name("original-name"))).with_attributes(name("replaced"));
  let graph = Source::maybe().to_mat(sink, Keep::right).with_attributes(name("whole-graph"));
  assert_names(&graph.run(&start()).expect("the stream runs"), "replaced", "whole-graph");
}

/// `AttributesSpec.scala:307-312`.
#[test]
fn use_the_initial_attributes_for_dispatcher() {
  let source = Source::from_graph(thread_name_snitching_stage(Attributes::dispatcher(MY_DISPATCHER)));
  assert_runs_on(&start(), &source, &on_my_dispatcher());
}

/// `AttributesSpec.scala:314-325`.
#[test]
fn use_an_explicit_attribute_on_the_stage_to_select_dispatcher() {
  let stage = thread_name_snitching_stage(Attributes::io_dispatcher());
  let source = Source::from_graph(stage.add_attributes(Attributes::dispatcher(MY_DISPATCHER)));
  assert_runs_on(&start(), &source, &on_my_dispatcher());
}

/// `AttributesSpec.scala:327-338`.
#[test]
fn use_the_most_specific_dispatcher_when_another_one_is_defined_on_a_surrounding_composed_graph() {
  let composed = snitch_on_io_dispatcher().via(identity()).add_attributes(Attributes::dispatcher(MY_DISPATCHER));
  assert_runs_on(&start(), &composed, &on_io_dispatcher());
}

/// `AttributesSpec.scala:340-353`.
#[test]
fn not_change_dispatcher_from_one_defined_on_a_surrounding_graph() {
  let source =
    snitch_on_io_dispatcher().via(identity()).async_boundary().add_attributes(Attributes::dispatcher(MY_DISPATCHER));
  assert_runs_on(&start(), &source, &on_io_dispatcher());
}

/// `AttributesSpec.scala:355-365`.
#[test]
fn change_dispatcher_when_defined_directly_on_top_of_the_async_boundary() {
  assert_the_dispatcher_on_top_of_the_async_boundary_wins();
}

/// `AttributesSpec.scala:600-611`: the case of `:355` in the Java DSL.
#[test]
fn change_dispatcher_when_defined_directly_on_top_of_the_async_boundary_in_the_java_dsl() {
  assert_the_dispatcher_on_top_of_the_async_boundary_wins();
}

fn assert_the_dispatcher_on_top_of_the_async_boundary_wins() {
  let source = snitch_on_io_dispatcher().async_boundary().with_attributes(Attributes::dispatcher(MY_DISPATCHER));
  assert_runs_on(&start(), &source, &on_my_dispatcher());
}

/// `AttributesSpec.scala:403-419`.
#[test]
fn make_the_attributes_on_flow_from_graph_behave_the_same_as_the_stage_itself() {
  assert_the_attributes_on_flow_from_graph_replace_those_of_the_stage();
}

/// `AttributesSpec.scala:629-649`: the case of `:403` in the Java DSL.
#[test]
fn make_the_attributes_on_flow_from_graph_behave_the_same_as_the_stage_itself_in_the_java_dsl() {
  assert_the_attributes_on_flow_from_graph_replace_those_of_the_stage();
}

fn assert_the_attributes_on_flow_from_graph_replace_those_of_the_stage() {
  let flow = attributes_flow(name("original-name")).with_attributes(name("replaced"));
  let attributes = Source::from_vec(Vec::new())
    .via_mat(flow, Keep::right)
    .with_attributes(name("source-flow"))
    .to_mat(Sink::ignore(), Keep::left)
    .with_attributes(name("whole-graph"))
    .run(&start())
    .expect("the stream runs");
  assert_names(&attributes, "replaced", "whole-graph");
}

/// `AttributesSpec.scala:421-446`.
#[test]
fn handle_attributes_on_a_composed_flow() {
  let flow = attributes_flow(name("original-name"))
    .via(identity())
    .with_attributes(name("replaced"))
    .add_attributes(whatever_attribute("whatever"))
    .with_attributes(name("replaced-again"))
    .add_attributes(whatever_attribute("replaced"));
  let attributes = Source::from_vec(Vec::new())
    .via_mat(flow, Keep::right)
    .to_mat(Sink::ignore(), Keep::left)
    .run(&start())
    .expect("the stream runs");
  assert_names(&attributes, "original-name", "replaced-again");
  assert_eq!(attributes.get::<WhateverAttribute>(), Some(&WhateverAttribute("replaced")));
  assert_eq!(attributes.get_first::<WhateverAttribute>(), Some(&WhateverAttribute("replaced")));
}

/// `AttributesSpec.scala:562-578`.
#[test]
fn make_the_attributes_on_a_sink_from_a_stage_behave_the_same_as_the_stage_itself() {
  assert_the_attributes_on_sink_from_graph_replace_those_of_the_stage();
}

/// `AttributesSpec.scala:651-671`: the case of `:562` in the Java DSL.
#[test]
fn make_the_attributes_on_sink_from_graph_behave_the_same_as_the_stage_itself_in_the_java_dsl() {
  assert_the_attributes_on_sink_from_graph_replace_those_of_the_stage();
}

fn assert_the_attributes_on_sink_from_graph_replace_those_of_the_stage() {
  let sink = Sink::from_graph(attributes_sink(name("original-name"))).with_attributes(name("replaced"));
  let graph = Source::from_vec(Vec::new()).to_mat(sink, Keep::right).with_attributes(name("whole-graph"));
  assert_names(&graph.run(&start()).expect("the stream runs"), "replaced", "whole-graph");
}

/// `AttributesSpec.scala:584-598`: the case of the Java DSL has `detach` where the one at `:340` has `map`.
#[test]
fn not_change_dispatcher_from_one_defined_on_a_graph_that_surrounds_a_detached_stage() {
  let detach = Flow::from_graph(GraphFragment::from_stage(Detacher::new()));
  let source =
    snitch_on_io_dispatcher().via(detach).async_boundary().add_attributes(Attributes::dispatcher(MY_DISPATCHER));
  assert_runs_on(&start(), &source, &on_io_dispatcher());
}

/// `AttributesSpec.scala:613-627`: the case of the Java DSL has `Sink.ignore` where the one at `:253` has `Sink.head`.
#[test]
fn make_the_attributes_on_an_ignored_source_from_graph_behave_the_same_as_the_stage_itself() {
  let attributes = Source::from_graph(attributes_source(name("original-name")))
    .with_attributes(name("replaced"))
    .to_mat(Sink::ignore(), Keep::left)
    .with_attributes(name("whole-graph"))
    .run(&start())
    .expect("the stream runs");
  assert_names(&attributes, "replaced", "whole-graph");
}

/// `AttributesSpec.scala:677-696`.
#[test]
fn be_defaults_and_not_used_when_more_specific_attributes_are_found() {
  let system = start();
  let my_dispatcher_materializer = system.with_attributes(Attributes::dispatcher(MY_DISPATCHER));
  let value = snitch_on_io_dispatcher().run_with(&head(), &my_dispatcher_materializer).expect("the stream runs");
  let thread_name = await_result(&value);
  assert!(thread_name.starts_with(&on_io_dispatcher()), "{thread_name}");
  my_dispatcher_materializer.shutdown();
}

/// `AttributesSpec.scala:737-744`.
#[test]
fn use_the_default_io_dispatcher_by_default() {
  let stage = thread_name_snitching_stage(Attributes::none()).add_attributes(Attributes::io_dispatcher());
  assert_runs_on(&start(), &Source::from_graph(stage), &on_io_dispatcher());
}

/// `AttributesSpec.scala:746-763`. `DispatchSettings` holds what the configuration says there.
#[test]
fn allow_for_specifying_a_custom_default_io_dispatcher() {
  const NAME: &str = "AttributesSpec-io-dispatcher-override";
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(DispatcherAttribute::IO_DISPATCHER, "my-io-dispatcher");
  let system = StreamSystem::named(NAME, &[MY_DISPATCHER, "my-io-dispatcher"], settings);
  let stage = thread_name_snitching_stage(Attributes::none()).add_attributes(Attributes::io_dispatcher());
  assert_runs_on(&system, &Source::from_graph(stage), &format!("{NAME}-my-io-dispatcher-"));
}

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
fn filtered_lists_the_most_specific_attribute_first() {
  let attrs = Attributes::from_attribute(CustomAttr(1)).and_attribute(CustomAttr(2)).and_attribute(CustomAttr(3));
  assert_eq!(attrs.get::<CustomAttr>(), Some(&CustomAttr(3)));
  assert_eq!(attrs.get_first::<CustomAttr>(), Some(&CustomAttr(1)));
  assert_eq!(attrs.filtered::<CustomAttr>(), vec![&CustomAttr(3), &CustomAttr(2), &CustomAttr(1)]);
}

#[test]
fn the_defaults_hold_every_mandatory_attribute() {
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
