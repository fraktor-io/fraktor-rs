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

//! What came of a question that has an id.

use core::error::Error;

use super::QuestionPreInjection;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::io::dns::client::DnsQuestion;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// Brings the reply of a DNS client, or the failure to get one, back to the injector.
///
/// Mirrors `AsyncDnsResolver.DnsQuestionAnswer`.
pub(crate) struct DnsQuestionAnswer {
  pub(super) reply_to: ActorRef,
  pub(super) request: QuestionPreInjection,
  pub(super) question: DnsQuestion,
  pub(super) result: Result<Message, Arc<dyn Error + Send + Sync>>,
}
