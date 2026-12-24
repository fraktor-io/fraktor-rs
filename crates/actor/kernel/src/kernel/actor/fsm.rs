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

//! The classic finite state machine actor, the state and stop values it
//! moves through, and the notices it sends to transition listeners.
//!
//! Mirrors the types of `org.apache.pekko.actor.FSM` (`FSM.scala`).

mod construction;
#[cfg(all(test, feature = "test-support"))]
mod construction_mbt_test;
mod current_state;
mod fsm_value;
mod log_entry;
mod log_reader;
mod logging;
#[cfg(all(test, feature = "test-support"))]
mod logging_mbt_test;
mod make_transition;
mod named_timers;
#[cfg(all(test, feature = "test-support"))]
mod named_timers_mbt_test;
mod state;
mod state_timeout;
mod state_timer;
#[cfg(all(test, feature = "test-support"))]
mod state_timer_mbt_test;
mod stop_reason;
mod subscribe_transition_call_back;
#[cfg(all(test, feature = "test-support"))]
mod termination_mbt_test;
mod timeout;
mod timer_mark;
mod timer_port;
mod transform_helper;
#[cfg(all(test, feature = "test-support"))]
mod transform_mbt_test;
mod transition;
#[cfg(all(test, feature = "test-support"))]
mod transition_mbt_test;
mod unsubscribe_transition_call_back;
mod view;

pub use current_state::CurrentState;
pub use fsm_value::Fsm;
pub use log_entry::FsmLogEntry;
pub use log_reader::FsmLogReader;
pub use state::FsmState;
pub use state_timeout::StateTimeout;
pub use stop_reason::FsmStopReason;
pub use subscribe_transition_call_back::SubscribeTransitionCallBack;
pub use timeout::FsmTimeout;
pub(crate) use timer_mark::{FsmTimerMark, FsmTimerMode};
pub(crate) use timer_port::{TimerPort, TimerRefusal};
pub use transform_helper::FsmTransformHelper;
pub use transition::Transition;
pub use unsubscribe_transition_call_back::UnsubscribeTransitionCallBack;
pub use view::{FsmView, FSM_TIMER_MAX_DELAY};
