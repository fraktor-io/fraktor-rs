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

//! Unit tests for [`TlsError`](super::TlsError).

use alloc::{borrow::ToOwned, string::ToString};
use core::error::Error;

use super::TlsError;

#[test]
fn the_display_text_names_the_failure_and_its_reason() {
  for (error, text) in [
    (TlsError::Failed("bad record".to_owned()), "TLS failed: bad record"),
    (TlsError::SessionRefused("unknown peer".to_owned()), "TLS session refused: unknown peer"),
    (TlsError::HandshakeInterrupted, "the connection ended during the TLS handshake"),
  ] {
    assert_eq!(error.to_string(), text);
  }
}

#[test]
fn the_error_has_no_source() {
  let error: &dyn Error = &TlsError::HandshakeInterrupted;

  assert!(error.source().is_none());
}
