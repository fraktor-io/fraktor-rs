// SPDX-License-Identifier: Apache-2.0

//! Asynchronous typed actor testing examples using `ActorTestKit` and `TestProbe`.
//!
//! Teaches:
//! - Spawning named and anonymous typed actors inside `ActorTestKit`
//! - Verifying replies with `TestProbe::expect_message`
//! - Stopping actors with `ActorTestKit::stop` and `stop_within` so names can be reused
//! - Observing a mocked behavior's incoming messages via `Behaviors::intercept`
//!
//! Pekko v2.0.0 reference:
//! - `actor-testkit-typed/src/test/scala/docs/org/apache/pekko/actor/testkit/typed/scaladsl/AsyncTestingExampleSpec.scala`
//!   (`#under-test`, `#test-header`, `#test-spawn`, `#test-spawn-anonymous`,
//!   `#test-stop-actors`, `#test-observe-mocked-behavior`, `#test-shutdown`)
//!
//! Run:
//! `cargo test -p fraktor-examples --test integration typed_async_testing`

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

mod echo {
  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors},
  };

  #[derive(Debug, PartialEq, Eq)]
  pub(super) struct Ping {
    pub(super) message: String,
    pub(super) response: ActorRef<Pong>,
  }

  #[derive(Debug, PartialEq, Eq)]
  pub(super) struct Pong {
    pub(super) message: String,
  }

  pub(super) fn behavior() -> Behavior<Ping> {
    Behaviors::receive_message(|Ping { message, response }| {
      response.tell(Pong { message });
      Behaviors::same()
    })
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PublishedMessage {
  index: usize,
  reply_to: ActorRef<usize>,
}

struct MonitorInterceptor<T: Clone + Send + 'static> {
  monitor: ActorRef<T>,
}

impl<T: Clone + Send + Sync + 'static> BehaviorInterceptor<T> for MonitorInterceptor<T> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    self.monitor.tell(message.clone());
    target.apply(ctx, message)
  }
}

#[test]
fn verifies_response_from_named_actor() {
  let mut test_kit = ActorTestKit::new("async-testing-named");
  let pinger = test_kit.spawn_named(echo::behavior(), "ping");
  let probe: TestProbe<echo::Pong> = test_kit.create_test_probe();

  pinger.tell(echo::Ping { message: "hello".to_string(), response: probe.actor_ref().clone() });
  probe.expect_message(echo::Pong { message: "hello".to_string() });

  test_kit.shutdown_test_kit();
}

#[test]
fn verifies_response_from_anonymous_actor() {
  let mut test_kit = ActorTestKit::new("async-testing-anonymous");
  let pinger = test_kit.spawn(echo::behavior());
  let probe: TestProbe<echo::Pong> = test_kit.create_test_probe();

  pinger.tell(echo::Ping { message: "hello".to_string(), response: probe.actor_ref().clone() });
  probe.expect_message(echo::Pong { message: "hello".to_string() });

  test_kit.shutdown_test_kit();
}

#[test]
fn stops_actors_under_test_and_reuses_name() {
  let mut test_kit = ActorTestKit::new("async-testing-stop");
  let probe: TestProbe<echo::Pong> = test_kit.create_test_probe();

  let pinger1 = test_kit.spawn_named(echo::behavior(), "pinger");
  pinger1.tell(echo::Ping { message: "hello".to_string(), response: probe.actor_ref().clone() });
  probe.expect_message(echo::Pong { message: "hello".to_string() });
  test_kit.stop(&pinger1);

  let pinger2 = test_kit.spawn_named(echo::behavior(), "pinger");
  pinger2.tell(echo::Ping { message: "hello".to_string(), response: probe.actor_ref().clone() });
  probe.expect_message(echo::Pong { message: "hello".to_string() });
  test_kit.stop_within(&pinger2, Duration::from_secs(10));

  test_kit.shutdown_test_kit();
}

#[test]
fn observes_mocked_behavior_with_probe() {
  let mut test_kit = ActorTestKit::new("async-testing-mock");
  let mocked_behavior = Behaviors::receive_message(|msg: PublishedMessage| {
    msg.reply_to.tell(msg.index);
    Behaviors::same()
  });

  let monitor_probe: TestProbe<PublishedMessage> = test_kit.create_test_probe();
  let ack_probe: TestProbe<usize> = test_kit.create_test_probe();
  let monitor_ref = monitor_probe.actor_ref().clone();
  let monitored = Behaviors::intercept(move || MonitorInterceptor { monitor: monitor_ref.clone() }, mocked_behavior);
  let mocked_publisher = test_kit.spawn(monitored);

  let messages = 3;
  for index in 0..messages {
    mocked_publisher.tell(PublishedMessage { index, reply_to: ack_probe.actor_ref().clone() });
  }

  for index in 0..messages {
    let observed = monitor_probe.receive_message();
    assert_eq!(observed.index, index);
    ack_probe.expect_message(index);
  }

  test_kit.shutdown_test_kit();
}
