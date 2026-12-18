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

//! Stage handler traits and logic container (`GraphStage.scala`, unified `Result<_, StreamError>`
//! contract).

mod async_binding;
mod async_callback;
mod async_callback_lifecycle;
mod async_feedback;
mod async_input;
mod async_input_queue;
mod callback_shared;
mod callback_state;
mod callback_waker;
mod cancellation_strategy;
mod create_context;
mod deferred_cancel;
mod feedback_promise;
mod in_handler;
mod materialization_env;
mod out_handler;
mod pending_wakers;
mod shared_source_message;
mod stage_async;
mod stage_context;
mod stage_logic;
mod stop_leftovers;
mod wake_gate;

pub(crate) use async_binding::AsyncBinding;
pub use async_callback::AsyncCallback;
pub(crate) use async_callback_lifecycle::AsyncCallbackLifecycle;
pub use async_feedback::AsyncFeedback;
pub(crate) use async_input::{AsyncInput, InputAction};
pub use async_input_queue::AsyncInputQueue;
pub(crate) use callback_shared::{CallbackHandler, CallbackShared};
pub(crate) use callback_state::{CallbackState, TrackedFeedback};
pub(crate) use callback_waker::CallbackWaker;
pub use cancellation_strategy::CancellationStrategy;
pub use create_context::CreateContext;
pub(crate) use feedback_promise::FeedbackPromise;
pub use in_handler::InHandler;
pub use materialization_env::MaterializationEnv;
pub use out_handler::OutHandler;
pub(crate) use pending_wakers::PendingWakers;
pub(crate) use shared_source_message::SharedSourceMessage;
pub(crate) use stage_async::{StageAsync, SubstreamPort};
pub use stage_context::StageContext;
pub use stage_logic::StageLogic;
pub(crate) use stop_leftovers::StopLeftovers;
pub(crate) use wake_gate::WakeGate;
