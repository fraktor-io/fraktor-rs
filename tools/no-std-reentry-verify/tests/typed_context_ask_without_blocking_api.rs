// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `ActorContext::ask` completes in a build of `fraktor-actor-typed` without
//! its `blocking-api` feature. Pekko's
//! `ActorContextImpl.ask` never blocks (`ActorContextImpl.scala:230-234`).
//! This crate depends on `fraktor-actor-typed` without the feature, in both its
//! default (no_std) and `--features std` runs.

extern crate alloc;

use alloc::{format, string::String, sync::Arc, vec::Vec};
use core::time::Duration;

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem as TypedActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use no_std_reentry_verify::LocalBoundary;

fn dilated(duration: Duration) -> Duration {
  let factor = std::env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

#[derive(Clone)]
struct Question {
  reply_to: ActorRef<String>,
}

fn responder() -> Behavior<Question> {
  Behaviors::receive_message(|Question { reply_to }| {
    reply_to.tell(String::from("answer"));
    Behaviors::same()
  })
}

#[test]
fn context_ask_completes_with_the_reply_without_blocking_api() {
  let outcomes = Arc::new(spin::Mutex::new(Vec::<String>::new()));
  let recorded = Arc::clone(&outcomes);
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let target = ctx.spawn(responder(), "responder");
    ctx.ask(
      &target,
      dilated(Duration::from_secs(3)),
      |reply_to| Question { reply_to },
      |result| match result {
        | Ok(reply) => format!("reply: {reply}"),
        | Err(error) => format!("failed: {error}"),
      },
    );
    let recorded = Arc::clone(&recorded);
    Behaviors::receive_message(move |outcome: String| {
      recorded.lock().push(outcome);
      Behaviors::same()
    })
  });

  let mut typed = TypedActorSystem::new(guardian, "typed-context-ask-without-blocking-api", Arc::new(LocalBoundary));
  typed.run_until_idle();

  assert_eq!(*outcomes.lock(), alloc::vec![String::from("reply: answer")]);
}
