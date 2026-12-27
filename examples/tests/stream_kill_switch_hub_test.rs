// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the graphs of the `stream_kill_switch_hub` example.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_kill_switch_hub::{
    broadcast_hub_graph, merge_hub_graph, publish_subscribe_graph, shared_kill_switch_graph, unique_kill_switch_graph,
  },
};
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, UniqueKillSwitch},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};

fn start(name: &str) -> (ActorSystem, StreamMaterializer) {
  let system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, mat)
}

fn counting() -> Source<i32> {
  Source::from_vec((1..=100).collect())
}

fn pull<T: Send + 'static>(system: &mut ActorSystem, subscriber: &CollectingSubscriber<T>, count: i64) {
  system.run_until_idle();
  subscriber.request(count).expect("subscribed");
  system.run_until_idle();
}

fn assert_failed_with<T: Send + 'static>(subscriber: &CollectingSubscriber<T>, expected: &StreamError) {
  let error = subscriber.end().expect("ended").expect_err("the stream fails and does not complete");
  assert!(error.same_instance(expected), "unexpected error {error}");
}

fn run_unique(
  system: &mut ActorSystem,
  mat: &StreamMaterializer,
) -> (UniqueKillSwitch, Arc<CollectingSubscriber<i32>>) {
  let subscriber = CollectingSubscriber::new();
  let (kill_switch, _) = unique_kill_switch_graph(counting(), subscriber.sink()).run(mat).expect("runs");
  pull(system, &subscriber, 2);
  assert_eq!(subscriber.items(), [1, 2]);
  assert!(subscriber.end().is_none(), "nobody has used the switch");
  (kill_switch, subscriber)
}

/// `KillSwitchDocSpec.scala:30-49`.
#[test]
fn shutdown_of_a_unique_switch_completes_its_stream_only() {
  let (mut system, mat) = start("unique-shutdown");
  let (kill_switch, stopped) = run_unique(&mut system, &mat);
  let (_other_switch, other) = run_unique(&mut system, &mat);

  kill_switch.shutdown();
  system.run_until_idle();
  assert!(matches!(stopped.end(), Some(Ok(()))));

  pull(&mut system, &other, 1);
  assert_eq!(other.items(), [1, 2, 3]);
  assert!(other.end().is_none(), "another run has a switch of its own");
  assert_eq!(stopped.items(), [1, 2]);
}

/// `KillSwitchDocSpec.scala:51-68`.
#[test]
fn abort_of_a_unique_switch_fails_its_stream_with_the_given_error() {
  let (mut system, mat) = start("unique-abort");
  let (kill_switch, subscriber) = run_unique(&mut system, &mat);
  let boom = StreamError::from_message("boom!");

  kill_switch.abort(boom.clone());
  kill_switch.shutdown();
  system.run_until_idle();
  assert_failed_with(&subscriber, &boom);
  assert_eq!(subscriber.items(), [1, 2]);
}

/// `KillSwitchDocSpec.scala:73-97`.
#[test]
fn shutdown_of_a_shared_switch_completes_running_and_later_streams() {
  let (mut system, mat) = start("shared-shutdown");
  let kill_switch = KillSwitches::shared("my-kill-switch");
  let subscribers = [CollectingSubscriber::new(), CollectingSubscriber::new()];
  for (subscriber, count) in subscribers.iter().zip([2, 1]) {
    shared_kill_switch_graph(counting(), &kill_switch, subscriber.sink()).run(&mat).expect("runs");
    pull(&mut system, subscriber, count);
    assert!(subscriber.end().is_none(), "nobody has used the switch");
  }

  kill_switch.shutdown();
  system.run_until_idle();
  let [last, delayed_last] = &subscribers;
  assert_eq!((last.items(), delayed_last.items()), (vec![1, 2], vec![1]));
  assert!(subscribers.iter().all(|subscriber| matches!(subscriber.end(), Some(Ok(())))));

  let late = CollectingSubscriber::new();
  shared_kill_switch_graph(counting(), &kill_switch, late.sink()).run(&mat).expect("runs");
  system.run_until_idle();
  assert!(late.items().is_empty());
  assert!(matches!(late.end(), Some(Ok(()))), "the switch stays used");
}

/// `KillSwitchDocSpec.scala:99-117`.
#[test]
fn abort_of_a_shared_switch_fails_every_stream_with_the_given_error() {
  let (mut system, mat) = start("shared-abort");
  let kill_switch = KillSwitches::shared("my-kill-switch");
  let subscribers = [CollectingSubscriber::new(), CollectingSubscriber::new()];
  for subscriber in &subscribers {
    shared_kill_switch_graph(counting(), &kill_switch, subscriber.sink()).run(&mat).expect("runs");
    pull(&mut system, subscriber, 1);
  }

  let boom = StreamError::from_message("boom!");
  kill_switch.abort(boom.clone());
  system.run_until_idle();
  for subscriber in &subscribers {
    assert_failed_with(subscriber, &boom);
  }
}

/// `HubsDocSpec.scala:31-55`; a failed producer leaves the hub running (`Hub.scala:72-73`).
#[test]
fn a_merge_hub_takes_producers_while_it_runs_and_outlives_a_failed_one() {
  let (mut system, mat) = start("merge-hub");
  let consumer = CollectingSubscriber::new();
  let to_consumer = merge_hub_graph(16, consumer.sink()).expect("a valid buffer size").run(&mat).expect("runs");
  for greeting in ["Hello!", "Hub!"] {
    Source::single(greeting).run_with(&to_consumer, &mat).expect("runs");
  }
  pull(&mut system, &consumer, 2);
  let mut items = consumer.items();
  items.sort_unstable();
  assert_eq!(items, ["Hello!", "Hub!"]);

  Source::<&str>::failed(StreamError::from_message("boom!")).run_with(&to_consumer, &mat).expect("runs");
  system.run_until_idle();
  assert!(consumer.end().is_none(), "the hub does not end with its producers");

  Source::single("Late!").run_with(&to_consumer, &mat).expect("runs");
  pull(&mut system, &consumer, 1);
  assert_eq!(consumer.items().last(), Some(&"Late!"));
}

#[test]
fn a_merge_hub_without_a_buffer_is_rejected() {
  let error = merge_hub_graph(0, CollectingSubscriber::<i32>::new().sink()).err().expect("no buffer");
  assert!(error.to_string().contains("Buffer size must be positive"), "unexpected error {error}");
}

fn attach<T: Send + 'static>(source: &Source<T, NotUsed>, mat: &StreamMaterializer) -> Arc<CollectingSubscriber<T>> {
  let subscriber = CollectingSubscriber::new();
  source.run_with(&subscriber.sink(), mat).expect("runs");
  subscriber
}

/// `HubsDocSpec.scala:57-77`; the buffer bounds the distance to the slowest consumer (`Hub.scala:483-485`).
#[test]
fn a_broadcast_hub_gives_every_element_to_each_consumer_within_its_buffer() {
  let (mut system, mat) = start("broadcast-hub");
  let from_producer = broadcast_hub_graph(counting(), 4).expect("a valid buffer size").run(&mat).expect("runs");
  let (fast, slow) = (attach(&from_producer, &mat), attach(&from_producer, &mat));

  pull(&mut system, &fast, 200);
  assert_eq!(fast.items(), [1, 2, 3, 4], "the slow consumer has taken nothing");
  assert!(slow.items().is_empty(), "a consumer gets only what it asks for");

  pull(&mut system, &slow, 200);
  let all: Vec<i32> = (1..=100).collect();
  assert_eq!((fast.items(), slow.items()), (all.clone(), all));
  assert!([fast, slow].iter().all(|consumer| matches!(consumer.end(), Some(Ok(())))));

  let late = attach(&from_producer, &mat);
  system.run_until_idle();
  assert!(late.items().is_empty());
  assert!(matches!(late.end(), Some(Ok(()))), "the hub remembers its completion");
}

/// `Hub.scala:474-475`.
#[test]
fn every_run_of_a_broadcast_hub_graph_is_a_hub_of_its_own() {
  let (mut system, mat) = start("broadcast-hub-runs");
  let graph = broadcast_hub_graph(counting(), 4).expect("a valid buffer size");
  let consumers = [(); 2].map(|()| attach(&graph.run(&mat).expect("runs"), &mat));
  let [asking, idle] = &consumers;
  pull(&mut system, asking, 10);
  assert_eq!(asking.items().len(), 10, "the idle consumer of the other hub does not slow this one down");
  assert!(idle.items().is_empty());
}

/// `Hub.scala:477-481`.
#[test]
fn a_failed_producer_fails_present_and_later_consumers_of_a_broadcast_hub() {
  let (mut system, mat) = start("broadcast-hub-failure");
  let boom = StreamError::from_message("boom!");
  let producer = Source::from_vec_then_fail((1..=10).collect::<Vec<i32>>(), boom.clone());
  let from_producer = broadcast_hub_graph(producer, 4).expect("a valid buffer size").run(&mat).expect("runs");
  let present = attach(&from_producer, &mat);
  system.run_until_idle();
  assert!(present.end().is_none(), "the producer has elements left and waits for the consumer");

  pull(&mut system, &present, 100);
  assert_failed_with(&present, &boom);
  let late = attach(&from_producer, &mat);
  system.run_until_idle();
  assert_failed_with(&late, &boom);
}

/// Subscribes after "early" was published, publishes "late", and returns what the subscriber received.
fn received_by_a_late_subscriber(name: &str, drained: bool) -> Vec<&'static str> {
  let (mut system, mat) = start(name);
  let (sink, source) = publish_subscribe_graph(16, 256).expect("valid buffer sizes").run(&mat).expect("runs");
  if drained {
    source.run_with(&Sink::ignore(), &mat).expect("runs");
  }
  Source::single("early").run_with(&sink, &mat).expect("runs");
  system.run_until_idle();
  let subscriber = attach(&source, &mat);
  pull(&mut system, &subscriber, 10);
  Source::single("late").run_with(&sink, &mat).expect("runs");
  system.run_until_idle();
  assert!(subscriber.end().is_none(), "the channel does not end with its producers");
  subscriber.items()
}

/// `HubsDocSpec.scala:88-93`: only a draining subscriber makes the channel drop what nobody listens to.
#[test]
fn a_drained_channel_drops_the_messages_that_nobody_listens_to() {
  assert_eq!(received_by_a_late_subscriber("channel-drained", true), ["late"]);
  assert_eq!(received_by_a_late_subscriber("channel-kept", false), ["early", "late"]);
}

/// `HubsDocSpec.scala:79-113`.
#[test]
fn a_subscriber_leaves_a_channel_without_ending_it_for_the_others() {
  let (mut system, mat) = start("channel-leave");
  let (sink, source) = publish_subscribe_graph(16, 256).expect("valid buffer sizes").run(&mat).expect("runs");
  let leaving = CollectingSubscriber::new();
  let (switch, _) = unique_kill_switch_graph(source.clone(), leaving.sink()).run(&mat).expect("runs");
  let staying = attach(&source, &mat);
  pull(&mut system, &leaving, 10);
  pull(&mut system, &staying, 10);
  for message in ["first", "second"] {
    Source::single(message).run_with(&sink, &mat).expect("runs");
    system.run_until_idle();
    switch.shutdown();
    system.run_until_idle();
  }
  assert_eq!(leaving.items(), ["first"]);
  assert!(matches!(leaving.end(), Some(Ok(()))));
  assert_eq!(staying.items(), ["first", "second"]);
  assert!(staying.end().is_none(), "the switch belongs to one subscriber");
}

#[test]
fn a_broadcast_hub_with_an_invalid_buffer_size_is_rejected() {
  for (buffer_size, message) in [
    (0, "Buffer size must be positive"),
    (3, "Buffer size must be a power of two"),
    (4096, "Buffer size larger then 4095 is not allowed"),
  ] {
    for error in [
      broadcast_hub_graph(counting(), buffer_size).err().expect("rejected"),
      publish_subscribe_graph::<i32>(16, buffer_size).err().expect("rejected"),
    ] {
      assert!(error.to_string().contains(message), "unexpected error {error}");
    }
  }
}
