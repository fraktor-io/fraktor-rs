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

//! Tuples of 2 to 22 elements that pass the typed ports of one junction (the `[2..22#...#]` blocks of
//! `ZipWithApply.scala.template:38-140` and `UnzipWithApply.scala.template:64-131`).

use crate::kernel::{
  error::StreamError,
  graph_ops::port_signals::push_element,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::StageContext,
};

/// A tuple with one element for each input of a [`ZipWith`](super::ZipWith) or each output of an
/// [`UnzipWith`](super::UnzipWith). The tuples of 2 to 22 elements implement it.
pub trait ElementTuple: Sized + Send + 'static {
  /// One typed inlet for each element.
  type Inlets: Copy;

  /// One typed outlet for each element.
  type Outlets: Copy;

  /// Number of elements.
  const PORTS: u8;

  /// Names the inlets `0..PORTS` of stage `stage`.
  fn inlets(stage: usize) -> Self::Inlets;

  /// Names the outlets `0..PORTS` of stage `stage`.
  fn outlets(stage: usize) -> Self::Outlets;

  /// Grabs the element of every inlet, from the first to the last.
  ///
  /// # Errors
  /// Returns an error if an inlet has no element of its type.
  fn grab(cx: &mut StageContext<'_>) -> Result<Self, StreamError>;

  /// Pushes each element to its outlet, from the first to the last, and drops those whose outlet is closed.
  ///
  /// # Errors
  /// Returns an error if an open outlet has no demand.
  fn push(self, cx: &mut StageContext<'_>) -> Result<(), StreamError>;
}

macro_rules! element_tuple {
  ($ports:literal: $($element:ident $port:tt),+) => {
    impl<$($element: Send + 'static),+> ElementTuple for ($($element,)+) {
      type Inlets = ($(Inlet<$element>,)+);
      type Outlets = ($(Outlet<$element>,)+);

      const PORTS: u8 = $ports;

      fn inlets(stage: usize) -> Self::Inlets {
        ($(Inlet::<$element>::new(stage, $port),)+)
      }

      fn outlets(stage: usize) -> Self::Outlets {
        ($(Outlet::<$element>::new(stage, $port),)+)
      }

      fn grab(cx: &mut StageContext<'_>) -> Result<Self, StreamError> {
        Ok(($(cx.grab::<$element>(InletId::new($port))?,)+))
      }

      fn push(self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        $(
          if !cx.is_closed_out(OutletId::new($port)) {
            push_element(cx, OutletId::new($port), self.$port)?;
          }
        )+
        Ok(())
      }
    }
  };
}

element_tuple!(2: A1 0, A2 1);
element_tuple!(3: A1 0, A2 1, A3 2);
element_tuple!(4: A1 0, A2 1, A3 2, A4 3);
element_tuple!(5: A1 0, A2 1, A3 2, A4 3, A5 4);
element_tuple!(6: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5);
element_tuple!(7: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6);
element_tuple!(8: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7);
element_tuple!(9: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8);
element_tuple!(10: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9);
element_tuple!(11: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10);
element_tuple!(12: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11);
element_tuple!(13: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12);
element_tuple!(14: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13);
element_tuple!(15: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14);
element_tuple!(16: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15);
element_tuple!(17: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16);
element_tuple!(18: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17);
element_tuple!(19: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18);
element_tuple!(20: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18, A20 19);
element_tuple!(21: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18, A20 19, A21 20);
element_tuple!(22: A1 0, A2 1, A3 2, A4 3, A5 4, A6 5, A7 6, A8 7, A9 8, A10 9, A11 10, A12 11, A13 12, A14 13, A15 14, A16 15, A17 16, A18 17, A19 18, A20 19, A21 20, A22 21);
