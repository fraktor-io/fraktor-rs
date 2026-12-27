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

//! The queue behind one mailbox, by who may take envelopes from it.

mod mailbox_queue;
mod own_consumer;
mod own_queue_value;
mod own_shared;
mod seat;

pub(crate) use mailbox_queue::MailboxQueue;
pub(crate) use own_consumer::OwnConsumer;
pub(crate) use own_queue_value::OwnQueue;
pub(crate) use seat::Seat;
