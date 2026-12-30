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

//! What came of a question that got its id from the injector.

use core::error::Error;

use crate::kernel::io::dns::client::Answer;
use crate::kernel::sync::Arc;

/// Tells a resolution what came of its question with this request id.
///
/// Mirrors `AsyncDnsResolver.InjectedDnsQuestionAnswer`.
pub(crate) struct InjectedDnsQuestionAnswer {
  pub(super) request_id: u64,
  pub(super) result: Result<Answer, Arc<dyn Error + Send + Sync>>,
}
