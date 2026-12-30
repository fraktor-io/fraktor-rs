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

//! A question that has no id yet.

use alloc::string::String;

use fraktor_actor_domain::dns::resolution::QuestionKind;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::io::dns::client::DnsQuestion;
use crate::kernel::timing::timeout::Timeout;

/// Asks the injector to put a question with an id of its own to a DNS client.
///
/// Mirrors `AsyncDnsResolver.DnsQuestionPreInjection` with its three cases. `request_id` tells the questions
/// of one resolution apart and never leaves this process.
#[derive(Clone)]
pub(crate) struct QuestionPreInjection {
  pub(super) request_id: u64,
  pub(super) resolver: ActorRef,
  pub(super) kind: QuestionKind,
  pub(super) name: String,
  pub(super) timeout: Timeout,
}

impl QuestionPreInjection {
  /// Returns the question as the DNS client gets it.
  pub(super) fn with_id(&self, id: i16) -> DnsQuestion {
    let name = self.name.clone();
    match self.kind {
      | QuestionKind::Ipv4 => DnsQuestion::Question4 { id, name },
      | QuestionKind::Ipv6 => DnsQuestion::Question6 { id, name },
      | QuestionKind::Srv => DnsQuestion::Srv { id, name },
    }
  }
}
