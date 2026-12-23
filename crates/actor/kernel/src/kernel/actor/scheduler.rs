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

//! Platform-independent scheduling contracts and cancellation primitives.

mod already_cancelled;
mod atomic_cancellable;
mod cancellable;
mod fn_scheduler_task;
mod inline_task_executor;
mod light_array_revolver_scheduler;
mod not_cancellable;
mod repeat_control;
mod repeating_message_task;
mod round_up;
mod schedule_error;
mod scheduled_tasks;
mod scheduler_log_event;
mod scheduler_task;
mod scheduler_trait;
mod system_scheduler;
mod task_executor;
mod task_holder;
mod weak_scheduler;
pub(crate) mod wheel;
mod wheel_state;

pub use already_cancelled::AlreadyCancelled;
pub use atomic_cancellable::AtomicCancellable;
pub use cancellable::Cancellable;
pub use fn_scheduler_task::FnSchedulerTask;
pub use inline_task_executor::InlineTaskExecutor;
pub use light_array_revolver_scheduler::LightArrayRevolverScheduler;
pub(crate) use not_cancellable::NotCancellable;
pub use repeat_control::RepeatControl;
pub(crate) use repeating_message_task::RepeatingMessageTask;
pub(crate) use round_up::{fixed_rate_next_deadline, round_up, wheel_deadline_rounded};
pub use schedule_error::ScheduleError;
pub(crate) use scheduler_log_event::SchedulerLogEvent;
pub use scheduler_task::SchedulerTask;
pub use scheduler_trait::Scheduler;
pub(crate) use system_scheduler::SystemScheduler;
pub use task_executor::TaskExecutor;
pub(crate) use task_holder::TaskHolder;
pub(crate) use weak_scheduler::WeakScheduler;
