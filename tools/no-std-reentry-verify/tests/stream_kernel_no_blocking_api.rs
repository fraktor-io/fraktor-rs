// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! #396: `fraktor-stream-kernel` must not force `fraktor-actor-kernel/blocking-api`
//! on non-ask `no_std` consumers linking `define_execution_host!(Host)` without
//! a deadline host.

#[cfg(not(feature = "std"))]
#[path = "../../../crates/fraktor-stream-kernel/tests/support/bridge_abort.rs"]
mod bridge_abort;

use std::sync::{Arc, Mutex};
#[cfg(not(feature = "std"))]
use std::time::Duration;

#[cfg(not(feature = "std"))]
use fraktor_actor_port::execution_host;
#[cfg(not(feature = "std"))]
use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  interpreter::{Connection, GraphInterpreter},
  operators::{recover::RecoverSource, sink::ForeachSink, FlowStage, MapStage, SinkStage, SourceStage},
  stage::{CreateContext, MaterializationEnv},
};
use no_std_reentry_verify::system;

#[test]
fn stream_kernel_runs_with_host_only_execution_host() {
  // Starting an ActorSystem references the deadline timer symbol if
  // `fraktor-actor-kernel/blocking-api` is enabled. Under default features of
  // `no-std-reentry-verify`, `TestExecutionHost` is registered with
  // `define_execution_host!(TestExecutionHost)` (no deadline host), so linking
  // succeeds only when `fraktor-stream-kernel` does not pull in `blocking-api`.
  let actor_system = system("StreamKernelNoBlockingApi");
  assert_eq!(actor_system.name(), "StreamKernelNoBlockingApi");

  let collected = Arc::new(Mutex::new(Vec::new()));
  let sink_collected = Arc::clone(&collected);

  let attributes = Attributes::none();
  let env = MaterializationEnv::default();
  let cx = CreateContext::new(&attributes, &env);
  let (source, _) =
    RecoverSource::from_vec(vec![1_i32, 2, 3]).create_logic_and_materialized_value(0, &cx).expect("source");
  let (flow, _) = MapStage::new(|n: i32| n * 10).create_logic_and_materialized_value(0, 1, &cx).expect("flow");
  let (sink, completion) = ForeachSink::new(move |n: i32| {
    sink_collected.lock().expect("lock").push(n);
  })
  .create_logic_and_materialized_value(1, &cx)
  .expect("sink");

  let mut interpreter = GraphInterpreter::new(
    vec![source, flow, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  let steps = interpreter.execute(100);
  assert!(steps > 0, "interpreter should execute stream events");
  assert!(completion.is_completed(), "sink should complete");
  assert_eq!(*collected.lock().expect("lock"), vec![10, 20, 30]);
}

#[cfg(not(feature = "std"))]
#[test]
fn missing_deadline_aborts_and_releases_upstream_once() {
  assert!(execution_host().deadline_timer().is_none());
  let err = bridge_abort::cancellation_failure(&StreamMaterializer::defaults(), Duration::from_secs(1));
  assert_eq!(err.to_string(), "AfterDelay requires a host deadline timer");
}
