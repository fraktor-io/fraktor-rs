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

//! Tuples of 2 to 22 elements that `ZipLatestWith` combines (the `[2..22#...#]` blocks of
//! `ZipLatestWithApply.scala.template:46-137`).

use crate::kernel::{
  buffer::release,
  error::StreamError,
  shape::{Inlet, InletId},
  stage::StageContext,
};

/// A tuple with one element for each input of a [`ZipLatestWith`](super::ZipLatestWith). The tuples of 2 to
/// 22 elements implement it.
///
/// An element goes into every row until the next one of its input replaces it, so each row gets a clone.
pub trait LatestElements: Sized + Send + 'static {
  /// One typed inlet for each element.
  type Inlets: Copy;

  /// The latest element of each input, if it has had one.
  type Latest: Send + 'static;

  /// Number of elements.
  const PORTS: u8;

  /// Name of the stage with this number of inputs, such as `ZipLatestWith2`.
  const STAGE_NAME: &'static str;

  /// Names the inlets `0..PORTS` of stage `stage`.
  fn inlets(stage: usize) -> Self::Inlets;

  /// Returns the state before any input has given an element.
  fn none() -> Self::Latest;

  /// Replaces the latest element of `inlet` by the one that has arrived there.
  ///
  /// # Errors
  /// Returns an error if `inlet` has no element of its type.
  fn grab(latest: &mut Self::Latest, cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError>;

  /// Clones the latest element of every input. Returns `None` while an input has had none.
  fn row(latest: &Self::Latest) -> Option<Self>;
}

macro_rules! latest_elements {
  ($ports:literal: $($element:ident $port:tt),+) => {
    impl<$($element: Clone + Send + 'static),+> LatestElements for ($($element,)+) {
      type Inlets = ($(Inlet<$element>,)+);
      type Latest = ($(Option<$element>,)+);

      const PORTS: u8 = $ports;
      const STAGE_NAME: &'static str = concat!("ZipLatestWith", $ports);

      fn inlets(stage: usize) -> Self::Inlets {
        ($(Inlet::<$element>::new(stage, $port),)+)
      }

      fn none() -> Self::Latest {
        ($(None::<$element>,)+)
      }

      fn grab(latest: &mut Self::Latest, cx: &mut StageContext<'_>, inlet: InletId) -> Result<(), StreamError> {
        $(
          if inlet == InletId::new($port) {
            release(latest.$port.replace(cx.grab(inlet)?));
          }
        )+
        Ok(())
      }

      fn row(latest: &Self::Latest) -> Option<Self> {
        Some(($(latest.$port.clone()?,)+))
      }
    }
  };
}

latest_elements!(2: A1 0, A2 1);
latest_elements!(3: A1 0, A2 1, A3 2);
latest_elements!(4: A1 0, A2 1, A3 2, A4 3);
latest_elements!(5: A1 0, A2 1, A3 2, A4 3, A5 4);
latest_elements!(6: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5);
latest_elements!(7: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6);
latest_elements!(8: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7);
latest_elements!(9: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8);
latest_elements!(10: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9);
latest_elements!(11: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10);
latest_elements!(12: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11);
latest_elements!(13: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12);
latest_elements!(14: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13);
latest_elements!(15: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14);
latest_elements!(16: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15);
latest_elements!(17: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16);
latest_elements!(18: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17);
latest_elements!(19: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18);
latest_elements!(20: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18, A20 19);
latest_elements!(21: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18, A20 19, A21 20);
latest_elements!(22: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18, A20 19, A21 20, A22 21);
