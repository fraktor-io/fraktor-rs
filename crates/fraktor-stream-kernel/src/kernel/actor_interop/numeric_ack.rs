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

use core::{any::Any, ptr};

use fraktor_stream_kernel_domain::actor_interop::NumericAck;

use crate::kernel::sync::Arc;

/// Reports whether the configured acknowledgement and the reply are one shared float. Scala's
/// `==` accepts the very same boxed number before it compares values (`BoxesRunTime.equals`), so a
/// boxed NaN acknowledges itself while an equal NaN in another box does not. A shared pointer is
/// the only acknowledgement whose reply can be the instance the stage holds: a float passed by
/// value is copied, so it compares by value only.
pub(super) fn is_same_shared_float(configured: &dyn Any, reply: &dyn Any) -> bool {
  same::<Arc<f64>>(configured, reply, Arc::ptr_eq)
    || same::<Arc<f32>>(configured, reply, Arc::ptr_eq)
    || same::<&'static f64>(configured, reply, |configured, reply| ptr::eq(*configured, *reply))
    || same::<&'static f32>(configured, reply, |configured, reply| ptr::eq(*configured, *reply))
}

fn same<T: Any>(configured: &dyn Any, reply: &dyn Any, is_same: impl FnOnce(&T, &T) -> bool) -> bool {
  match (configured.downcast_ref::<T>(), reply.downcast_ref::<T>()) {
    | (Some(configured), Some(reply)) => is_same(configured, reply),
    | _ => false,
  }
}

pub(super) fn numeric_ack_from_payload(payload: &dyn Any) -> Option<NumericAck> {
  if let Some(value) = payload.downcast_ref::<f64>() {
    return Some(NumericAck::Double(value.to_bits()));
  }
  if let Some(value) = payload.downcast_ref::<f32>() {
    return Some(NumericAck::Float(value.to_bits()));
  }
  payload
    .downcast_ref::<i64>()
    .copied()
    .or_else(|| payload.downcast_ref::<i32>().map(|&value| i64::from(value)))
    .or_else(|| payload.downcast_ref::<i16>().map(|&value| i64::from(value)))
    .or_else(|| payload.downcast_ref::<i8>().map(|&value| i64::from(value)))
    .or_else(|| {
      let &value = payload.downcast_ref::<char>()?;
      u16::try_from(u32::from(value)).ok().map(i64::from)
    })
    .map(NumericAck::Integer)
}
