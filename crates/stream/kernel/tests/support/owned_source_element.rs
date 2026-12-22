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

use fraktor_stream_kernel::kernel::{error::StreamError, shape::InletId, stage::StageContext};

pub(crate) struct OwnedSourceElement(pub(crate) i64);

impl OwnedSourceElement {
  pub(crate) fn grab(cx: &mut StageContext<'_>, inlet: InletId) -> Result<i64, StreamError> {
    cx.grab_with(inlet, |value| {
      value.downcast_ref::<Self>().map(|value| value.0).or_else(|| value.downcast_ref::<i64>().copied())
    })
    .flatten()
    .ok_or_else(|| StreamError::from_message("unexpected actor-ref source element"))
  }
}
