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

//! Async callbacks (`AsyncCallback`, `ConcurrentAsyncCallback`, `GraphStage.scala`): the handle,
//! the feedback of `invokeWithFeedback`, the state every handle of one callback shares, and the
//! per-stage registry that starts and stops them.

mod async_callback;
mod async_feedback;
mod feedback_promise;
mod lifecycle;
mod pending_wakers;
mod shared;
mod stage_async;
mod state;
mod stop_leftovers;
mod waker;

pub use async_callback::AsyncCallback;
pub use async_feedback::AsyncFeedback;
pub(crate) use feedback_promise::FeedbackPromise;
pub(crate) use lifecycle::AsyncCallbackLifecycle;
pub(crate) use pending_wakers::PendingWakers;
pub(crate) use shared::{CallbackHandler, CallbackShared};
pub(crate) use stage_async::{StageAsync, StageSharedEnv, SubstreamPort};
pub(crate) use state::{CallbackState, MakeInput, TrackedFeedback};
pub(crate) use stop_leftovers::StopLeftovers;
pub(crate) use waker::CallbackWaker;
