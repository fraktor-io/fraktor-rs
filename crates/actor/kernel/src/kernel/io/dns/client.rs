// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The messages between a resolver and its DNS clients.
//!
//! A DNS client is an actor that sends the questions it gets to one name server. The messages are those of
//! `org.apache.pekko.io.dns.internal.DnsClient`.

mod answer;
mod dns_question;
mod drop_request;
mod dropped;
mod duplicate_id;

pub use answer::Answer;
pub use dns_question::DnsQuestion;
pub use drop_request::DropRequest;
pub use dropped::Dropped;
pub use duplicate_id::DuplicateId;
