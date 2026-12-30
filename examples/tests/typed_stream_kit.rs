// SPDX-License-Identifier: Apache-2.0

//! Runs the streams of the `stream_typed_*` examples under `ActorTestKit`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  timing::timeout::Timeout,
};
use fraktor_examples::stream_collecting_subscriber::CollectingSubscriber;
use fraktor_stream_kernel::kernel::error::StreamError;
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// The probes dilate this limit.
pub(crate) const LIMIT: Duration = Duration::from_secs(5);

/// Runs `test` on a system without log output, and shuts the materializer and the system down.
pub(crate) fn with_streams(name: &str, test: impl FnOnce(&ActorTestKit, &TypedMaterializer)) {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup(name, setup);
  let materializer = StreamTypedBundle::system_materializer(kit.system()).expect("the materializer starts");
  test(&kit, &materializer);
  materializer.shutdown();
  kit.shutdown_test_kit();
}

/// Runs the actors on this thread until they have no more work.
pub(crate) fn settle(materializer: &TypedMaterializer) {
  let streams = materializer.stream_materializer();
  streams.supervisor().expect("a running materializer has a supervisor").system().run_until_idle();
}

/// Asks for every element and runs the actors until they have no more work.
pub(crate) fn drain<T: Send + 'static>(materializer: &TypedMaterializer, subscriber: &CollectingSubscriber<T>) {
  settle(materializer);
  subscriber.request(i64::MAX).expect("the stream takes the demand");
  settle(materializer);
}

/// Returns the error that ended the stream of `subscriber`.
pub(crate) fn failure_of<T: Send + 'static>(subscriber: &CollectingSubscriber<T>) -> StreamError {
  subscriber.end().expect("the stream has ended").expect_err("the stream has failed")
}

pub(crate) fn dilated(kit: &ActorTestKit, duration: Duration) -> Timeout {
  Timeout::new(kit.test_kit_settings().dilated(duration))
}

pub(crate) fn texts(values: &[&str]) -> Vec<String> {
  values.iter().map(|&value| value.to_owned()).collect()
}
