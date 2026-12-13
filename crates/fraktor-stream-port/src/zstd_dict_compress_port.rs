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

//! A digested zstd compression dictionary (`ZstdDictCompress`).

use core::any::Any;

/// A dictionary digested at its own level, which a compression context references.
pub trait ZstdDictCompressPort: Send {
  /// Releases the digested dictionary (`close`); a context can no longer load it.
  fn close(&mut self);

  /// The adaptor's own type, so its context can reference the native dictionary.
  fn as_any(&self) -> &dyn Any;
}
