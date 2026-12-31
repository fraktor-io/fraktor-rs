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

//! The actor that resolves names with the help of DNS clients, and the DNS client for TCP.

mod async_dns_resolver;
mod didnt_drop;
mod dns_question_answer;
mod dns_resolution_actor;
mod injected_dns_question_answer;
mod no_free_request_id;
mod pending_attempt;
mod question_pre_injection;
mod request_id_injector;
mod resolution_answer;
mod resolve_failed;
mod tcp_dns_client;
mod tcp_dns_client_error;
mod unexpected_response;
mod unknown_host;

pub use async_dns_resolver::AsyncDnsResolver;
pub(crate) use didnt_drop::DidntDrop;
pub(crate) use dns_question_answer::DnsQuestionAnswer;
pub(crate) use injected_dns_question_answer::InjectedDnsQuestionAnswer;
pub(crate) use question_pre_injection::QuestionPreInjection;
pub use resolve_failed::ResolveFailed;
pub use tcp_dns_client::TcpDnsClient;
pub use tcp_dns_client_error::TcpDnsClientError;
pub use unknown_host::UnknownHost;
