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

//! Zero-timeout context asks without typed blocking-api.

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef, actor_system::ActorSystem, behavior::Behaviors, context::ActorContext,
};
use no_std_reentry_verify::LocalBoundary;
use spin::Mutex;

#[derive(Clone)]
enum Question {
  Plain(ActorRef<u32>),
  Status(ActorRef<StatusReply<u32>>),
}

#[test]
fn zero_timeout_sends_both_questions_and_maps_each_failure_once() {
  let addresses = Arc::new(Mutex::new(Vec::new()));
  let failures = Arc::new(Mutex::new(Vec::new()));
  let received = Arc::clone(&addresses);
  let mapped = Arc::clone(&failures);
  let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<bool>| {
    let received = Arc::clone(&received);
    let target = ctx.spawn(
      Behaviors::receive_message(move |question| {
        match question {
          | Question::Plain(reply) => {
            received.lock().push(("plain", reply.to_nothing()));
            reply.tell(42);
          },
          | Question::Status(reply) => {
            received.lock().push(("status", reply.to_nothing()));
            reply.tell(StatusReply::success(42));
          },
        }
        Behaviors::same()
      }),
      "target",
    );
    ctx.ask(&target, Duration::ZERO, Question::Plain, |result| {
      assert!(result.is_err());
      false
    });
    ctx.ask_with_status(&target, Duration::ZERO, Question::Status, |result| {
      assert!(result.is_err());
      true
    });
    let mapped = Arc::clone(&mapped);
    Behaviors::receive_message(move |status| {
      mapped.lock().push(status);
      Behaviors::same()
    })
  });
  let mut system = ActorSystem::new(guardian, "context-zero", Arc::new(LocalBoundary));
  system.run_until_idle();
  assert_eq!(*failures.lock(), [false, true]);
  let dead = system.dead_letters::<u32>().to_nothing();
  assert_eq!(*addresses.lock(), [("plain", dead.clone()), ("status", dead)]);
}
