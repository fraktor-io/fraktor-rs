// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The context a behavior runs in.

mod actor_context;
mod ask_request;
mod child_behavior;
mod effector_scope;
mod effector_turn;
mod pipe_handle;
mod pipe_to_self_request;
mod piped_failure;
mod piped_run;
mod schedule_once_payload;
mod sent_ask;

pub use actor_context::{ActorContext, ErasedMessageAdapter};
pub use ask_request::{AskRequest, ErasedAskRequestFactory, ErasedAskRequestSender, ErasedAskResponseMapper};
pub use child_behavior::ChildBehavior;
#[doc(hidden)]
pub use effector_scope::EffectorScope;
#[doc(hidden)]
pub use effector_turn::EffectorTurn;
pub use pipe_handle::PipeHandle;
pub use pipe_to_self_request::{PipeToSelfRequest, PipedAdaptation};
pub use piped_failure::PipedFailure;
pub use piped_run::PipedRun;
pub use schedule_once_payload::ScheduleOncePayload;
pub use sent_ask::SentAsk;
