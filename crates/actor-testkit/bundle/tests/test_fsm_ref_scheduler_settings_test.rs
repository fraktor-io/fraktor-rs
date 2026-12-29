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

use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_fsm_ref::TestFsmRef;

const TICK_20MS: Duration = Duration::from_millis(20);
const MAX_20MS: Duration = Duration::from_millis(42_949_672_940);
const OVER_20MS: Duration = Duration::from_nanos(42_949_672_940_000_001);
const EXPECTED_OVER_20MS: &str =
  "Task scheduled with [42949672] seconds delay, which is too far in future, maximum delay is [42949671] seconds";

#[cfg(not(windows))]
const TICK_1MS: Duration = Duration::from_millis(1);
#[cfg(not(windows))]
const MAX_1MS: Duration = Duration::from_millis(2_147_483_647);
#[cfg(not(windows))]
const OVER_1MS: Duration = Duration::from_nanos(2_147_483_647_000_001);
#[cfg(not(windows))]
const EXPECTED_OVER_1MS: &str =
  "Task scheduled with [2147483] seconds delay, which is too far in future, maximum delay is [2147482] seconds";

fn panic_text(call: impl FnOnce()) -> String {
  let payload = catch_unwind(AssertUnwindSafe(call)).expect_err("expected panic on calling thread");
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  payload.downcast_ref::<&str>().map(|text| (*text).to_string()).expect("panic carries text")
}

fn machine_with_default_timeout(context: &mut ActorContext<'_>, over: Duration) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, ());
  fsm.when(1, |_ctx: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Ok(Some(FsmState::stay()))
  });
  fsm.when_with_state_timeout(
    2,
    Some(over),
    |_ctx: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| Ok(Some(FsmState::stay())),
  );
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

fn verify_tick(tick: Duration, exact: Duration, over: Duration, expected_msg: &str) {
  let setup = ActorSystemSetup::empty()
    .and(Dispatchers::new(vec![DispatcherConfig {
      id: CALLING_THREAD_DISPATCHER_ID.to_string(),
      kind: DispatcherKind::CallingThread,
    }]))
    .with_setup(SchedulerSettings::new(tick));
  let mut system = ActorSystem::with_setup("TestFsmRefSchedulerSettings", Arc::new(ChannelBoundary::new()), setup);
  let fsm = TestFsmRef::new(&mut system, move |context| machine_with_default_timeout(context, over));

  fsm.set_state(Some(1), None, Some(exact));
  assert!(fsm.is_state_timer_active());

  fsm.start_single_timer("single", Message::new("tick"), exact);
  assert!(fsm.is_timer_active("single"));

  assert_eq!(panic_text(|| fsm.set_state(Some(1), None, Some(over))), expected_msg);
  assert_eq!(panic_text(|| fsm.set_state(Some(2), None, None)), expected_msg);
  assert_eq!(panic_text(|| fsm.start_single_timer("single", Message::new("tick"), over)), expected_msg);
  assert_eq!(panic_text(|| fsm.start_timer_with_fixed_delay("delay", Message::new("tick"), over)), expected_msg);
  assert_eq!(panic_text(|| fsm.start_timer_at_fixed_rate("rate", Message::new("tick"), over)), expected_msg);

  system.terminate();
}

#[test]
fn test_fsm_ref_uses_custom_20ms_scheduler_tick_duration() {
  verify_tick(TICK_20MS, MAX_20MS, OVER_20MS, EXPECTED_OVER_20MS);
}

#[cfg(not(windows))]
#[test]
fn test_fsm_ref_uses_custom_1ms_scheduler_tick_duration() {
  verify_tick(TICK_1MS, MAX_1MS, OVER_1MS, EXPECTED_OVER_1MS);
}
