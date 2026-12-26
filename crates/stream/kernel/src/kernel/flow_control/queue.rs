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

//! External stream queues (`BoundedSourceQueue.scala`, `QueueSource.scala`, `QueueOfferResult.scala`,
//! `Sinks.scala` `QueueSink`).

mod bounded_queue_stage;
mod bounded_source_queue;
mod offer_future;
mod pull_future;
mod queue_error;
mod queue_offer_result;
mod queue_sink_stage;
mod queue_source_stage;
mod sink_queue_with_cancel;
mod source_queue_with_complete;

pub use bounded_queue_stage::BoundedQueueStage;
pub use bounded_source_queue::BoundedSourceQueue;
pub use offer_future::OfferFuture;
pub use pull_future::PullFuture;
pub use queue_error::QueueError;
pub use queue_offer_result::QueueOfferResult;
pub use queue_sink_stage::QueueSinkStage;
pub use queue_source_stage::QueueSourceStage;
pub use sink_queue_with_cancel::SinkQueueWithCancel;
pub use source_queue_with_complete::SourceQueueWithComplete;
