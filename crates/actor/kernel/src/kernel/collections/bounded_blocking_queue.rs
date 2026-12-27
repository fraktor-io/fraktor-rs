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

//! A queue of limited capacity whose callers wait for room and for
//! elements, Pekko's `org.apache.pekko.util.BoundedBlockingQueue`.

mod backing_queue;
mod blocking_queue;
mod bounded_blocking_queue_error;
mod drain_target;
mod priority_backing_queue;
mod queue_drain_error;
mod queue_iterator_error;
mod queue_offer_error;
mod snapshot_iterator;
mod tagged;

pub use backing_queue::BackingQueue;
pub use blocking_queue::BoundedBlockingQueue;
pub use bounded_blocking_queue_error::BoundedBlockingQueueError;
pub use drain_target::DrainTarget;
pub use priority_backing_queue::PriorityBackingQueue;
pub use queue_drain_error::QueueDrainError;
pub use queue_iterator_error::QueueIteratorError;
pub use queue_offer_error::QueueOfferError;
pub use snapshot_iterator::BoundedBlockingQueueIterator;
pub use tagged::Tagged;
