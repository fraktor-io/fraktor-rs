// SPDX-License-Identifier: Apache-2.0

//! Dynamic stream control: `KillSwitches::single`, `KillSwitches::shared`, `MergeHub`, and
//! `BroadcastHub`.
//!
//! Teaches:
//! - Completing a running stream with `KillSwitch::shutdown` and failing it with `KillSwitch::abort`
//! - Ending several streams with one `SharedKillSwitch`
//! - Attaching producers to a running consumer through the sink that a `MergeHub` materializes
//! - Attaching consumers to a running producer through the source that a `BroadcastHub` materializes,
//!   where the slowest consumer limits the others
//! - Joining both hubs to a publish-subscribe channel that subscribers enter and leave
//!
//! The streams of Pekko's examples tick once a second. Here a subscriber asks for the elements, so
//! the output does not depend on time.
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/KillSwitchDocSpec.scala:33-47` (`#unique-shutdown`)
//! - `docs/src/test/scala/docs/stream/KillSwitchDocSpec.scala:54-66` (`#unique-abort`)
//! - `docs/src/test/scala/docs/stream/KillSwitchDocSpec.scala:75-95` (`#shared-shutdown`)
//! - `docs/src/test/scala/docs/stream/KillSwitchDocSpec.scala:102-115` (`#shared-abort`)
//! - `docs/src/test/scala/docs/stream/HubsDocSpec.scala:34-52` (`#merge-hub`)
//! - `docs/src/test/scala/docs/stream/HubsDocSpec.scala:58-76` (`#broadcast-hub`)
//! - `docs/src/test/scala/docs/stream/HubsDocSpec.scala:82-86` (`#pub-sub-1`)
//! - `docs/src/test/scala/docs/stream/HubsDocSpec.scala:88-93` (`#pub-sub-2`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_kill_switch_hub`

use std::{
  io::{self, Write},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_examples::{
  run_example,
  stream_collecting_subscriber::CollectingSubscriber,
  stream_kill_switch_hub::{
    broadcast_hub_graph, merge_hub_graph, publish_subscribe_graph, shared_kill_switch_graph, unique_kill_switch_graph,
  },
};
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn counting() -> Source<i32> {
  Source::from_vec((1..=1_000).collect())
}

/// Runs the streams until `subscriber` has `count` more elements.
fn pull<T: Send + 'static>(
  system: &mut ActorSystem,
  subscriber: &CollectingSubscriber<T>,
  count: i64,
) -> io::Result<()> {
  system.run_until_idle();
  subscriber.request(count).map_err(stream_error)?;
  system.run_until_idle();
  Ok(())
}

fn run_unique(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let stopped = CollectingSubscriber::new();
  let (kill_switch, _) = unique_kill_switch_graph(counting(), stopped.sink()).run(mat).map_err(stream_error)?;
  pull(system, &stopped, 2)?;
  writeln!(out, "unique before shutdown: {stopped}")?;
  kill_switch.shutdown();
  system.run_until_idle();
  writeln!(out, "unique after shutdown: {stopped}")?;

  let failed = CollectingSubscriber::new();
  let (kill_switch, _) = unique_kill_switch_graph(counting(), failed.sink()).run(mat).map_err(stream_error)?;
  pull(system, &failed, 1)?;
  kill_switch.abort(StreamError::from_message("boom!"));
  system.run_until_idle();
  writeln!(out, "unique after abort: {failed}")
}

fn run_shared(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let shutdown = KillSwitches::shared("my-kill-switch");
  let (last, delayed_last) = (CollectingSubscriber::new(), CollectingSubscriber::new());
  for (subscriber, count) in [(&last, 2), (&delayed_last, 1)] {
    shared_kill_switch_graph(counting(), &shutdown, subscriber.sink()).run(mat).map_err(stream_error)?;
    pull(system, subscriber, count)?;
  }
  shutdown.shutdown();
  system.run_until_idle();
  writeln!(out, "shared after shutdown, first: {last}")?;
  writeln!(out, "shared after shutdown, second: {delayed_last}")?;

  let abort = KillSwitches::shared("my-kill-switch");
  let subscribers = [CollectingSubscriber::new(), CollectingSubscriber::new()];
  for subscriber in &subscribers {
    shared_kill_switch_graph(counting(), &abort, subscriber.sink()).run(mat).map_err(stream_error)?;
    pull(system, subscriber, 1)?;
  }
  abort.abort(StreamError::from_message("boom!"));
  system.run_until_idle();
  let [first, second] = &subscribers;
  writeln!(out, "shared after abort, first: {first}")?;
  writeln!(out, "shared after abort, second: {second}")
}

fn run_merge_hub(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let consumer = CollectingSubscriber::new();
  let graph = merge_hub_graph(16, consumer.sink()).map_err(stream_error)?;
  let to_consumer = graph.run(mat).map_err(stream_error)?;
  for greeting in ["Hello!", "Hub!"] {
    Source::single(greeting).run_with(&to_consumer, mat).map_err(stream_error)?;
  }
  pull(system, &consumer, 2)?;

  let mut items = consumer.items();
  // Independent producers have no order between them.
  items.sort_unstable();
  writeln!(out, "merge hub: {items:?}")?;
  writeln!(out, "merge hub still running: {}", consumer.end().is_none())
}

fn run_broadcast_hub(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let graph = broadcast_hub_graph(counting(), 4).map_err(stream_error)?;
  let from_producer = graph.run(mat).map_err(stream_error)?;
  let (fast, slow) = (CollectingSubscriber::new(), CollectingSubscriber::new());
  for consumer in [&fast, &slow] {
    from_producer.run_with(&consumer.sink(), mat).map_err(stream_error)?;
  }
  pull(system, &slow, 1)?;
  pull(system, &fast, 100)?;
  // The hub buffers 4 elements, so the fast consumer cannot get further ahead.
  writeln!(out, "broadcast hub, slow: {slow}")?;
  writeln!(out, "broadcast hub, fast: {fast}")?;
  pull(system, &slow, 3)?;
  writeln!(out, "broadcast hub, slow after 3 more: {slow}")?;
  writeln!(out, "broadcast hub, fast after 3 more: {fast}")
}

fn run_publish_subscribe(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let (sink, source) = publish_subscribe_graph(16, 256).map_err(stream_error)?.run(mat).map_err(stream_error)?;
  let publish = |system: &mut ActorSystem, message: &'static str| {
    Source::single(message).run_with(&sink, mat).map_err(stream_error)?;
    system.run_until_idle();
    Ok::<_, io::Error>(())
  };
  // Without this subscriber the hub would keep the messages that nobody listens to.
  source.run_with(&Sink::ignore(), mat).map_err(stream_error)?;
  publish(system, "Nobody listens")?;

  let (leaving, staying, late) =
    (CollectingSubscriber::new(), CollectingSubscriber::new(), CollectingSubscriber::new());
  let (switch, _) = unique_kill_switch_graph(source.clone(), leaving.sink()).run(mat).map_err(stream_error)?;
  source.run_with(&staying.sink(), mat).map_err(stream_error)?;
  pull(system, &leaving, 10)?;
  pull(system, &staying, 10)?;
  publish(system, "Hello world!")?;

  switch.shutdown();
  source.run_with(&late.sink(), mat).map_err(stream_error)?;
  pull(system, &late, 10)?;
  publish(system, "Bye!")?;
  writeln!(out, "publish-subscribe, left early: {leaving}")?;
  writeln!(out, "publish-subscribe, stayed: {staying}")?;
  writeln!(out, "publish-subscribe, joined late: {late}")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("StreamKillSwitchHub", Arc::new(ChannelBoundary::new()), setup);
  let supervisor = StreamSupervisor::start(&system).map_err(io::Error::other)?;
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  run_unique(&mut system, &mat, out)?;
  run_shared(&mut system, &mat, out)?;
  run_merge_hub(&mut system, &mat, out)?;
  run_broadcast_hub(&mut system, &mat, out)?;
  run_publish_subscribe(&mut system, &mat, out)?;
  mat.shutdown();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
