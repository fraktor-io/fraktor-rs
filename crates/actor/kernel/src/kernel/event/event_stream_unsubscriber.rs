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

//! The `/system` actor that watches event stream subscribers and unsubscribes
//! them upon termination (`org.apache.pekko.event.EventStreamUnsubscriber`).

mod register;
mod unregister_if_no_more_subscribed_channels;
mod unsubscriber_actor;

pub(crate) use register::Register;
pub(crate) use unregister_if_no_more_subscribed_channels::UnregisterIfNoMoreSubscribedChannels;
pub(crate) use unsubscriber_actor::EventStreamUnsubscriber;
pub(crate) use unsubscriber_actor::UNSUBSCRIBER_LOG_SOURCE;
