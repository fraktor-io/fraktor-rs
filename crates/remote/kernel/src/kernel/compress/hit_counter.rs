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

//! Which strings the frames of a peer carry most often (`InboundCompressions.scala:374-405,470-497`).

use alloc::{string::String, vec::Vec};
use core::mem::take;

use fraktor_actor_kernel::kernel::collections::frequency_sketch::{FastFrequencySketch, FastFrequencySketchSettings};

use super::{HeavyHitters, HeavyHittersError};

/// The frequencies of the strings one peer sent, and the most frequent of them.
pub(crate) struct HitCounter {
  sketch: FastFrequencySketch<str>,
  hitters: HeavyHitters<String>,
  used: bool,
}

impl HitCounter {
  /// A counter for a table of up to `max` entries. It starts as used, so the first advertisement
  /// follows the first frame even when that frame carries nothing to count.
  pub(crate) fn new(max: u16) -> Result<Self, HeavyHittersError> {
    let settings = FastFrequencySketchSettings::default();
    Ok(Self {
      sketch: FastFrequencySketch::new(i32::from(max), settings),
      hitters: HeavyHitters::new(u32::from(max))?,
      used: true,
    })
  }

  /// A frame carried `value`; the empty string is not counted.
  pub(crate) fn hit(&mut self, value: &str) {
    if value.is_empty() {
      return;
    }
    self.sketch.increment(value);
    self.hitters.update_borrowed(value, i64::from(self.sketch.frequency(value)));
    self.used = true;
  }

  /// The most frequent strings when a frame was counted since the last call, and `None` for an idle
  /// peer, which needs no new table.
  pub(crate) fn take_hitters(&mut self) -> Option<Vec<String>> {
    take(&mut self.used).then(|| self.hitters.iter().cloned().collect())
  }
}
