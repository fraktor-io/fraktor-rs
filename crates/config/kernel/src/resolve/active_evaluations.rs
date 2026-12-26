// SPDX-License-Identifier: Apache-2.0

//! Evaluations that have begun and not ended.

use alloc::{string::String, vec::Vec};

use fraktor_config_domain::resolve::{VisitError, VisitStack};

use crate::{
  config_error::ConfigError,
  resolve::{evaluation_key::EvaluationKey, halt::Halt},
  value::ConfigPath,
};

/// Bounds the native call depth, in KiB of an unoptimized build. Definitions of one field that build on
/// each other do not count for the configured depth, so they need a bound of their own. This one leaves
/// a reserve in the 2 MiB stack of a Rust thread, and it admits 64 nested substitutions with one list or
/// object around each of them.
const MAX_NATIVE_KIB: usize = 1728;

/// Native stack of an evaluation that begins or ends at a merge stack. Measured: up to 7.6 KiB.
const STACK_KIB: usize = 8;

/// Native stack of a definition directly inside another definition. Measured: up to 10.5 KiB.
const NESTED_DEFINITION_KIB: usize = 11;

#[derive(Debug)]
struct Frame {
  key: EvaluationKey,
  path: ConfigPath,
  counted: bool,
  /// Native stack in use up to this evaluation.
  native_kib: usize,
  head: Option<usize>,
}

/// Stack of active evaluations. Each one knows the outermost evaluation that a broken cycle inside it
/// led back to.
#[derive(Debug)]
pub(crate) struct ActiveEvaluations {
  frames: Vec<Frame>,
  depth: VisitStack,
}

impl ActiveEvaluations {
  pub(crate) fn new(max_depth: usize) -> Self {
    Self { frames: Vec::new(), depth: VisitStack::new(max_depth) }
  }

  pub(crate) fn enter(&mut self, key: EvaluationKey, path: &ConfigPath) -> Result<(), Halt> {
    if let Some(head) = self.frames.iter().position(|frame| frame.key == key) {
      return Err(self.cycle(head, path));
    }
    let definition = matches!(key, EvaluationKey::Definition { .. });
    let native_kib = self.frames.last().map_or(STACK_KIB, |outer| {
      let nested = definition && matches!(outer.key, EvaluationKey::Definition { .. });
      outer.native_kib + if nested { NESTED_DEFINITION_KIB } else { STACK_KIB }
    });
    if native_kib > MAX_NATIVE_KIB {
      return Err(ConfigError::ExpansionExceeded { limit: MAX_NATIVE_KIB as u64 }.into());
    }
    let counted = definition && self.frames.iter().rfind(|frame| frame.counted).is_none_or(|frame| frame.path != *path);
    if counted {
      let node = u32::try_from(self.frames.len()).unwrap_or(u32::MAX);
      self.depth.push(node).map_err(|err| match err {
        | VisitError::Cycle => self.cycle(self.frames.len() - 1, path),
        | VisitError::DepthExceeded => ConfigError::ExpansionExceeded { limit: self.depth.capacity() as u64 }.into(),
      })?;
    }
    self.frames.push(Frame { key, path: path.clone(), counted, native_kib, head: None });
    Ok(())
  }

  /// Ends the innermost evaluation and returns the head that its result depends on.
  pub(crate) fn leave(&mut self) -> Option<usize> {
    let frame = self.frames.pop()?;
    if frame.counted {
      self.depth.pop();
    }
    if let Some(head) = frame.head.filter(|head| *head < self.frames.len()) {
      self.depend_on(head);
    }
    frame.head
  }

  /// Notes that the innermost evaluation left out a link to the evaluation at `head`.
  pub(crate) fn depend_on(&mut self, head: usize) {
    if let Some(frame) = self.frames.last_mut() {
      frame.head = Some(frame.head.map_or(head, |known| known.min(head)));
    }
  }

  pub(crate) fn innermost(&self) -> usize {
    self.frames.len().saturating_sub(1)
  }

  /// Returns the innermost evaluation of `path`.
  pub(crate) fn index_of(&self, path: &ConfigPath) -> Option<usize> {
    self.frames.iter().rposition(|frame| frame.path == *path)
  }

  pub(crate) fn cycle(&self, head: usize, path: &ConfigPath) -> Halt {
    let mut chain: Vec<String> = Vec::new();
    for frame in &self.frames[head..] {
      let name = frame.path.render();
      if chain.last() != Some(&name) {
        chain.push(name);
      }
    }
    let end = path.render();
    if chain.len() == 1 || chain.last() != Some(&end) {
      chain.push(end);
    }
    Halt::Cycle { head, chain }
  }
}
