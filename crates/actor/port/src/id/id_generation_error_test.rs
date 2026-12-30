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

//! Unit tests for [`IdGenerationError`](crate::id::IdGenerationError).

use alloc::string::ToString;

use crate::id::IdGenerationError;

use core::error;
#[test]
fn the_display_text_names_the_failure() {
  let texts =
    [IdGenerationError::EntropyUnavailable, IdGenerationError::StateUnavailable].map(|error| error.to_string());
  assert!(texts[0].contains("entropy source"), "{texts:?}");
  assert!(texts[1].contains("state"), "{texts:?}");
}

// The error is reported to callers that box `core::error::Error`, so the
// implementation must expose the trait the port promises.
#[test]
fn the_error_implements_core_error() {
  fn as_core_error<'a>(error: &'a (dyn error::Error + 'static)) -> &'a (dyn error::Error + 'static) {
    error
  }
  let _ = as_core_error(&IdGenerationError::EntropyUnavailable);
}
