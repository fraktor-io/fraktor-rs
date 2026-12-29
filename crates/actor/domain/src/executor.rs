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

//! Pure judgments for executor permit acquisition, termination settling,
//! fatal delivery state transitions, per-actor CallingThread locking, the queues of
//! departed CallingThread senders, the queues of a fork-join pool, the yields of a long-lived
//! worker, the rounds of its lookout, and the thread that takes its queue over.

mod calling_thread_lock_decision;
mod calling_thread_queue_visits;
mod default_dispatcher_decision;
mod fatal_delivery_state;
mod fork_join_decision;
mod lookout_round;
mod permit_acquire_decision;
mod pool_drain_decision;
mod pool_drain_input;
mod queue_leave_decision;
mod queue_rescue;
mod runs_before_yield;
mod termination_settle_decision;
mod termination_settle_input;
mod worker_count_decision;
mod worker_count_input;

#[cfg(test)]
mod calling_thread_lock_decision_test;
#[cfg(test)]
mod calling_thread_queue_visits_test;
#[cfg(test)]
mod default_dispatcher_decision_test;
#[cfg(test)]
mod fatal_delivery_state_test;
#[cfg(test)]
mod fork_join_decision_test;
#[cfg(test)]
mod lookout_round_test;
#[cfg(test)]
mod permit_acquire_decision_test;
#[cfg(test)]
mod pool_drain_decision_test;
#[cfg(test)]
mod queue_rescue_test;
#[cfg(test)]
mod runs_before_yield_test;
#[cfg(test)]
mod termination_settle_decision_test;
#[cfg(test)]
mod worker_count_decision_test;

pub use calling_thread_lock_decision::CallingThreadLockDecision;
pub use calling_thread_queue_visits::CallingThreadQueueVisits;
pub use default_dispatcher_decision::DefaultDispatcherDecision;
pub use fatal_delivery_state::FatalDeliveryState;
pub use fork_join_decision::is_served_before;
pub use lookout_round::LookoutRound;
pub use permit_acquire_decision::PermitAcquireDecision;
pub use pool_drain_decision::PoolDrainDecision;
pub use pool_drain_input::PoolDrainInput;
pub use queue_leave_decision::QueueLeaveDecision;
pub use queue_rescue::QueueRescue;
pub use runs_before_yield::RunsBeforeYield;
pub use termination_settle_decision::TerminationSettleDecision;
pub use termination_settle_input::TerminationSettleInput;
pub use worker_count_decision::WorkerCountDecision;
pub use worker_count_input::WorkerCountInput;
