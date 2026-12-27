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

//! `ByteStringParser.ParsingLogic` (`ByteStringParser.scala:37-133`).

use alloc::{boxed::Box, format, vec};
use core::{error::Error, marker::PhantomData};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::byte_string_parser::ParseRecursionBudget;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::{ByteReader, IllegalStateError, NextParseStep, ParseError, ParseStep, Truncation},
  operators::{FlowStage, SharedCore},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

const DEFAULT_RECURSION_LIMIT: u32 = 1000;
const COMPACTION_THRESHOLD: u32 = 16;

type InitialStep<T> = Result<Box<dyn ParseStep<T>>, StreamError>;
type ParseStepFactory<T> = Arc<dyn Fn() -> InitialStep<T> + Send + Sync>;

/// Parses a byte stream into elements with a chain of [`ParseStep`]s.
pub struct ByteStringParserStage<T> {
  initial: ParseStepFactory<T>,
  recursion_limit: u32,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for ByteStringParserStage<T> {
  fn clone(&self) -> Self {
    Self {
      initial: self.initial.clone(),
      recursion_limit: self.recursion_limit,
      attributes: self.attributes.clone(),
      _element: PhantomData,
    }
  }
}

impl<T: Send + 'static> ByteStringParserStage<T> {
  /// Creates a reusable parser whose initial [`ParseStep`] is built fresh on every materialization
  /// (`startWith`).
  #[must_use]
  pub fn new<P: ParseStep<T> + 'static>(initial: impl Fn() -> P + Send + Sync + 'static) -> Self {
    Self::with_factory(move || Ok(Box::new(initial())))
  }

  /// Creates a reusable parser whose initial [`ParseStep`] can be refused. An `Err` of `initial`
  /// fails that materialization, like an exception from `createLogic`.
  #[must_use]
  pub fn try_new<P, E>(initial: impl Fn() -> Result<P, E> + Send + Sync + 'static) -> Self
  where
    P: ParseStep<T> + 'static,
    E: Error + Send + Sync + 'static,
  {
    Self::with_factory(move || match initial() {
      | Ok(step) => Ok(Box::new(step)),
      | Err(error) => Err(StreamError::from_error(error)),
    })
  }

  fn with_factory(initial: impl Fn() -> InitialStep<T> + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn() -> InitialStep<T> + Send + Sync> = Box::new(initial);
    Self {
      initial: Arc::from(boxed),
      recursion_limit: DEFAULT_RECURSION_LIMIT,
      attributes: Attributes::name("ByteStringParser"),
      _element: PhantomData,
    }
  }

  /// Sets how many steps without output one handler call may take (`recursionLimit`).
  #[must_use]
  pub const fn with_recursion_limit(mut self, recursion_limit: u32) -> Self {
    self.recursion_limit = recursion_limit;
    self
  }
}

struct ParsingState<T> {
  buffer: ByteString,
  current: Box<dyn ParseStep<T>>,
  accept_upstream_finish: bool,
  until_compact: u32,
  recursion_limit: u32,
}

impl<T: Send + 'static> ParsingState<T> {
  fn can_parse(&self) -> bool {
    !self.buffer.is_empty() || self.current.can_work_without_input()
  }

  fn truncate(&self, cx: &mut StageContext<'_>) {
    match self.current.on_truncation() {
      | Truncation::Complete => cx.complete_stage(),
      | Truncation::Fail(error) => cx.fail_stage(error),
    }
  }

  fn do_parse(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut budget = ParseRecursionBudget::new(self.recursion_limit);
    loop {
      let Some(next) = budget.try_step() else {
        cx.fail_stage(StreamError::from_error(IllegalStateError::new(format!(
          "Parsing logic didn't produce result after {} steps. Aborting processing to avoid infinite cycles. In the \
           unlikely case that the parsing logic needs more recursion, override ParsingLogic.recursionLimit.",
          self.recursion_limit
        ))));
        return Ok(());
      };
      budget = next;
      if !self.do_parse_inner(cx)? {
        return Ok(());
      }
    }
  }

  // Returns `true` when the step produced no element and parsing continues at once.
  fn do_parse_inner(&mut self, cx: &mut StageContext<'_>) -> Result<bool, StreamError> {
    let closed = cx.is_closed_in(InletId::new(0));
    if !self.can_parse() {
      if !closed {
        cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
      } else if self.accept_upstream_finish {
        cx.complete_stage();
      } else {
        self.truncate(cx);
      }
      return Ok(false);
    }
    let mut reader = ByteReader::new(self.buffer.clone());
    match self.current.parse(&mut reader) {
      | Ok(parsed) => {
        self.accept_upstream_finish = parsed.accept_upstream_finish;
        let produced = parsed.result.is_some();
        if let Some(element) = parsed.result {
          cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
        }
        match parsed.next_step {
          | NextParseStep::Finished => {
            cx.complete_stage();
            return Ok(false);
          },
          | NextParseStep::Same => {},
          | NextParseStep::Step(step) => self.current = step,
        }
        self.buffer = reader.remaining_data();
        Ok(!produced)
      },
      | Err(ParseError::NeedMoreData) => {
        self.accept_upstream_finish = false;
        if self.current.can_work_with_partial_data() {
          self.buffer = reader.remaining_data();
        }
        if closed {
          self.truncate(cx);
        } else {
          cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
        }
        Ok(false)
      },
      | Err(ParseError::Failed(error)) => {
        cx.fail_stage(error);
        Ok(false)
      },
    }
  }
}

struct ParsingInHandler<T> {
  state: SharedCore<ParsingState<T>>,
}

impl<T: Send + 'static> InHandler for ParsingInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.state.run(|state| {
      state.buffer = state.buffer.concat(&chunk);
      state.until_compact -= 1;
      if state.until_compact == 0 {
        state.until_compact = COMPACTION_THRESHOLD;
        state.buffer = state.buffer.compact();
      }
      state.do_parse(cx)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| {
      if cx.is_available_out(OutletId::new(0)) {
        state.do_parse(cx)
      } else {
        if !state.can_parse() {
          if state.accept_upstream_finish {
            cx.complete_stage();
          } else {
            state.truncate(cx);
          }
        }
        Ok(())
      }
    })
  }
}

struct ParsingOutHandler<T> {
  state: SharedCore<ParsingState<T>>,
}

impl<T: Send + 'static> OutHandler for ParsingOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.state.run(|state| state.do_parse(cx))
  }
}

impl<T: Send + 'static> FlowStage for ByteStringParserStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let state = SharedCore::new(
      ParsingState {
        buffer: ByteString::empty(),
        current: (self.initial)()?,
        accept_upstream_finish: true,
        until_compact: COMPACTION_THRESHOLD,
        recursion_limit: self.recursion_limit,
      },
      "ByteStringParser",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("ByteStringParser");
    logic.set_attributes(&effective);
    logic.set_in_handler(0, Box::new(ParsingInHandler { state: state.clone() }));
    logic.set_out_handler(0, Box::new(ParsingOutHandler { state: state.clone() }));
    logic.set_post_stop_fallible(move || state.run(|state| StreamError::catching(|| state.current.on_stop())));
    Ok((logic, NotUsed))
  }
}
