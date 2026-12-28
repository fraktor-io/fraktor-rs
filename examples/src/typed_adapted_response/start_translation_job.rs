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

//! Request sent to the backend in the typed `message_adapter` example.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::BackendResponse;

/// Asks the backend to translate `site` as job `job_id`.
pub struct StartTranslationJob {
  /// The job ID the frontend assigned.
  pub job_id: usize,
  /// The site to translate.
  pub site: String,
  /// Where the backend reports the job.
  pub reply_to: ActorRef<BackendResponse>,
}
