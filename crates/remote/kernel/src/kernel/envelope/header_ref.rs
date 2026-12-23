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

//! A sender, recipient, or manifest in the header.

use alloc::string::String;

/// A header reference: a compression-table index or a literal. The encoder borrows the literal as
/// `HeaderRef<&str>`; the decoder owns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderRef<T = String> {
  /// An entry of the peer's compression table.
  Compressed(u16),
  /// A literal. The empty sender or recipient literal is read as no reference
  /// (`EnvelopeHeader::sender`); the empty manifest stays a literal.
  Literal(T),
}
