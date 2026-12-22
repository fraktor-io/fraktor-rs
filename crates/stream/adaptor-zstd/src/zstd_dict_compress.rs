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

//! `ZstdDictCompress` on libzstd.

use std::{any::Any, sync::Arc};

use fraktor_stream_port::zstd::ZstdDictCompressPort;
use zstd::zstd_safe::{create_cdict, CDict};

/// A dictionary digested at its level. A context that references it shares the native dictionary,
/// so closing the dictionary only stops new contexts from loading it.
pub struct ZstdDictCompress {
  dictionary: Option<Arc<CDict<'static>>>,
}

impl ZstdDictCompress {
  /// Digests `dictionary` at `level` (`new ZstdDictCompress(dictionary, level)`).
  #[must_use]
  pub fn new(dictionary: &[u8], level: i32) -> Self {
    Self { dictionary: Some(Arc::new(create_cdict(dictionary, level))) }
  }

  /// The native dictionary, unless it is closed.
  pub(crate) fn shared(&self) -> Option<Arc<CDict<'static>>> {
    self.dictionary.clone()
  }
}

impl ZstdDictCompressPort for ZstdDictCompress {
  fn close(&mut self) {
    self.dictionary = None;
  }

  fn as_any(&self) -> &dyn Any {
    self
  }
}
