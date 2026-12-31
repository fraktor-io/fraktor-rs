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

//! Unified stream failure types (`StreamError` and Pekko-aligned error kinds, #1884).

mod abrupt_stage_termination_error;
mod abrupt_termination_error;
mod additional_subscriber_error;
mod buffer_overflow_error;
mod materializer_error;
mod message_stream_error;
mod never_materialized_error;
mod no_more_elements_needed_error;
mod no_such_element_error;
mod normal_shutdown_error;
mod null_element_error;
mod one_by_one;
mod spec_violation_error;
mod stream_detached_error;
mod stream_error;
mod stream_limit_reached_error;
mod subscriber_threw_error;
mod subscription_timeout_error;
mod watched_actor_terminated_error;

pub use abrupt_stage_termination_error::AbruptStageTerminationError;
pub use abrupt_termination_error::AbruptTerminationError;
pub use additional_subscriber_error::AdditionalSubscriberError;
pub use buffer_overflow_error::BufferOverflowError;
pub use materializer_error::MaterializerError;
pub use message_stream_error::MessageStreamError;
pub use never_materialized_error::NeverMaterializedError;
pub use no_more_elements_needed_error::NoMoreElementsNeededError;
pub use no_such_element_error::NoSuchElementError;
pub use normal_shutdown_error::NormalShutdownError;
pub use null_element_error::NullElementError;
pub(crate) use one_by_one::OneByOne;
pub use spec_violation_error::SpecViolationError;
pub use stream_detached_error::StreamDetachedError;
pub use stream_error::StreamError;
pub use stream_limit_reached_error::StreamLimitReachedError;
pub use subscriber_threw_error::SubscriberThrewError;
pub use subscription_timeout_error::SubscriptionTimeoutError;
pub use watched_actor_terminated_error::WatchedActorTerminatedError;
