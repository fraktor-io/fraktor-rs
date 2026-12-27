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
use fraktor_remote_kernel_domain::compression_table::HeavyHitterCapacity;

use super::{CountMinSketch, HeavyHitters};
use crate::kernel::artery::artery_settings::HeavyHitterSketch;

/// Frequency sketch backing [`HitCounter`] (`InboundCompressions.scala:397-404`).
enum Sketch {
  Fast(FastFrequencySketch<str>),
  CountMin(CountMinSketch),
}

/// The frequencies of the strings one peer sent, and the most frequent of them.
pub(crate) struct HitCounter {
  sketch: Sketch,
  hitters: HeavyHitters<String>,
  used: bool,
}

impl HitCounter {
  /// Default depth of `CountMinSketchFrequencySketch` (`InboundCompressions.scala:399`).
  const COUNT_MIN_DEPTH: u32 = 16;
  /// Default width of `CountMinSketchFrequencySketch` (`InboundCompressions.scala:399`).
  const COUNT_MIN_WIDTH: u32 = 1024;

  /// A counter for a table of size `capacity` using `sketch_kind`. It starts as used, so the first
  /// advertisement follows the first frame even when that frame carries nothing to count.
  pub(crate) fn new(capacity: HeavyHitterCapacity, sketch_kind: HeavyHitterSketch) -> Self {
    let hitters = HeavyHitters::with_capacity(capacity);
    let sketch = match sketch_kind {
      | HeavyHitterSketch::Fast => {
        let entries = i32::try_from(capacity.max()).unwrap_or(i32::MAX);
        let sketch = FastFrequencySketch::new(entries, FastFrequencySketchSettings::default())
          .expect("a heavy hitter capacity of at most 2^16 gives a valid sketch width");
        Sketch::Fast(sketch)
      },
      | HeavyHitterSketch::CountMin => {
        let cms = CountMinSketch::new(Self::COUNT_MIN_DEPTH, Self::COUNT_MIN_WIDTH, 0)
          .expect("16x1024 CountMinSketch dimensions are always valid");
        Sketch::CountMin(cms)
      },
    };
    Self { sketch, hitters, used: true }
  }

  /// A frame carried `value`; the empty string is not counted.
  pub(crate) fn hit(&mut self, value: &str) {
    if value.is_empty() {
      return;
    }
    let frequency = match &mut self.sketch {
      | Sketch::Fast(sketch) => {
        sketch.increment(value);
        i64::from(sketch.frequency(value))
      },
      | Sketch::CountMin(sketch) => sketch.add_and_estimate(value, 1).unwrap_or(0),
    };
    self.hitters.update_borrowed(value, frequency);
    self.used = true;
  }

  /// The most frequent strings when a frame was counted since the last call, and `None` for an idle
  /// peer, which needs no new table.
  pub(crate) fn take_hitters(&mut self) -> Option<Vec<String>> {
    take(&mut self.used).then(|| self.hitters.iter().cloned().collect())
  }
}
