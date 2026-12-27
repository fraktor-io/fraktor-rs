// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the graphs of the `stream_graph_dsl` example.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_graph_dsl::{reusing_a_flow, simple_graph, unconnected_zip},
};
use fraktor_stream_kernel::kernel::{materializer::StreamMaterializer, stage_actor::StreamSupervisor};

fn start(name: &str) -> (ActorSystem, StreamMaterializer) {
  let system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, mat)
}

#[test]
fn both_branches_of_the_broadcast_reach_the_merge() {
  let (mut system, mat) = start("graph-dsl-simple");
  let subscriber = CollectingSubscriber::new();
  simple_graph(&subscriber.sink()).expect("a closed graph").run(&mat).expect("runs");
  system.run_until_idle();

  subscriber.request(19).expect("subscribed");
  system.run_until_idle();
  assert_eq!(subscriber.items().len(), 19, "the graph gives no more than was asked for");
  assert!(subscriber.end().is_none(), "one element is left");

  subscriber.request(1).expect("subscribed");
  system.run_until_idle();
  let mut items = subscriber.items();
  items.sort_unstable();
  let expected: Vec<i32> = (31..=40).flat_map(|element| [element, element]).collect();
  assert_eq!(items, expected);
  assert!(matches!(subscriber.end(), Some(Ok(()))));
}

#[test]
fn a_reused_flow_serves_both_sinks_and_both_values_are_kept() {
  let (mut system, mat) = start("graph-dsl-reused-flow");
  let (top, bottom) = (CollectingSubscriber::new(), CollectingSubscriber::new());
  let graph =
    reusing_a_flow(&top.sink().map_materialized_value(|_| "top"), &bottom.sink().map_materialized_value(|_| 2_u8))
      .expect("a closed graph");
  assert_eq!(graph.run(&mat).expect("runs"), ("top", 2_u8));
  system.run_until_idle();

  top.request(1).expect("subscribed");
  system.run_until_idle();
  assert!(top.items().is_empty(), "a broadcast waits for all its outlets");

  bottom.request(1).expect("subscribed");
  system.run_until_idle();
  for subscriber in [&top, &bottom] {
    assert_eq!(subscriber.items(), [2]);
    assert!(matches!(subscriber.end(), Some(Ok(()))));
  }
}

/// `GraphDSLDocSpec.scala:55-72`.
#[test]
fn a_zip_without_a_downstream_is_rejected() {
  let error = unconnected_zip().err().expect("the outlet of the zip is open");
  assert_eq!(error.to_string(), "UnwiredPort");
}
