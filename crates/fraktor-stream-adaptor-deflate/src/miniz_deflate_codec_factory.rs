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

//! Creates the `miniz_oxide` deflate codecs.

use alloc::boxed::Box;

use fraktor_stream_port::{DeflateCodecFactoryPort, DeflaterPort, InflaterPort, PortIoError};

use crate::{MinizDeflater, MinizInflater};

/// The deflate codecs of `miniz_oxide`.
#[derive(Debug, Clone, Copy, Default)]
pub struct MinizDeflateCodecFactory;

impl DeflateCodecFactoryPort for MinizDeflateCodecFactory {
  fn new_deflater(&self, level: i32, nowrap: bool) -> Result<Box<dyn DeflaterPort>, PortIoError> {
    Ok(Box::new(MinizDeflater::new(level, nowrap)?))
  }

  fn new_inflater(&self, nowrap: bool) -> Box<dyn InflaterPort> {
    Box::new(MinizInflater::new(nowrap))
  }
}
