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

//! What a [`FlattenStage`](super::FlattenStage) does with a source that shows what it has
//! (`StreamOfStreams.scala:127-205`, `FlattenConcat.scala:139-216,263-286`).

use alloc::boxed::Box;

use fraktor_stream_domain::substream::InnerSourceTurn;

use super::{inner_source::InnerSource, PresentedInner};
use crate::kernel::{buffer::release, error::StreamError, operators::stateful_map_concat::LookAhead};

/// The first step with a source that is read.
pub(super) enum InnerArrival<T> {
  /// Goes on without the source.
  Discard,
  /// Takes its first element at once.
  Emit(InnerSource<T>),
  /// Fails at once.
  Fail(StreamError),
  /// Gives it a slot. The failure, if any, counts when its turn comes.
  Enqueue(InnerSource<T>, Option<StreamError>),
}

impl<T: Send + 'static> InnerArrival<T> {
  /// Decides for a stage that keeps the order of its sources or not (`ordered`), whose receiver has asked for
  /// an element (`available`), and in which something waits for that demand already (`waits`).
  ///
  /// # Errors
  ///
  /// Returns the panic of an iterator that is asked whether it has an element, which fails the stage.
  pub(super) fn decide(
    presented: PresentedInner<T>,
    ordered: bool,
    available: bool,
    waits: bool,
  ) -> Result<Self, StreamError> {
    Ok(match presented {
      | PresentedInner::Empty => Self::Discard,
      | PresentedInner::Elements(elements) => {
        let mut inner = InnerSource::Shown(LookAhead::new(Box::new(elements.map(Ok))));
        let turn = |has_next| InnerSourceTurn::of_elements(ordered, available, waits, has_next);
        // A source that waits even without an element is not asked for one (`FlattenConcat.scala:157`).
        let has_next = turn(false) != InnerSourceTurn::Queued && !inner.is_closed()?;
        match turn(has_next) {
          | InnerSourceTurn::AtOnce => Self::Emit(inner),
          | InnerSourceTurn::Queued => Self::Enqueue(inner, None),
          | InnerSourceTurn::Discarded => {
            release(inner);
            Self::Discard
          },
        }
      },
      | PresentedInner::Failed(error) => match InnerSourceTurn::of_failure(ordered, available, waits) {
        | InnerSourceTurn::Queued => Self::Enqueue(InnerSource::Over, Some(error)),
        | InnerSourceTurn::AtOnce | InnerSourceTurn::Discarded => Self::Fail(error),
      },
    })
  }
}
