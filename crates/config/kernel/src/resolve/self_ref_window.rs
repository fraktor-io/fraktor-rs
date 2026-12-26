// SPDX-License-Identifier: Apache-2.0

//! Window of a merge-stack layer that is being evaluated (#1015).

use alloc::vec::Vec;

use fraktor_config_domain::resolve::LayerWindow;

use crate::{
  resolve::RetainedLayers,
  value::{ConfigPath, ConfigValue},
};

/// What a self-reference to `path` may read while a layer of the merge stack there is evaluated.
#[derive(Debug, Clone)]
pub(crate) struct SelfRefWindow {
  path: ConfigPath,
  /// The layer that is evaluated.
  definition: ConfigValue,
  window: LayerWindow,
  /// The layers that `window` selects.
  layers: Vec<ConfigValue>,
  /// Results found while this window was the innermost one. They may have looked backward in it, so
  /// they hold until it closes.
  retained: RetainedLayers,
}

impl SelfRefWindow {
  pub(crate) fn new(path: &ConfigPath, window: LayerWindow, stack: &[ConfigValue], index: usize) -> Self {
    let layers = match window {
      | LayerWindow::Below(below) => stack[below.start()..below.end()].to_vec(),
      | LayerWindow::Unwindowed | LayerWindow::Closed => Vec::new(),
    };
    Self { path: path.clone(), definition: stack[index].clone(), window, layers, retained: RetainedLayers::default() }
  }

  /// Returns the innermost of `windows` at exactly `path`.
  pub(crate) fn innermost<'w>(windows: &'w [Self], path: &ConfigPath) -> Option<&'w Self> {
    windows.iter().rev().find(|window| window.path == *path)
  }

  /// Returns `true` when both windows belong to the same definition of the same field.
  pub(crate) fn same_definition(&self, other: &Self) -> bool {
    self.path == other.path
      && self.window == other.window
      && self.definition.is_same_occurrence(&other.definition)
      && self.layers == other.layers
  }

  pub(crate) fn path(&self) -> &ConfigPath {
    &self.path
  }

  pub(crate) fn window(&self) -> LayerWindow {
    self.window
  }

  pub(crate) fn layers(&self) -> &[ConfigValue] {
    &self.layers
  }

  pub(crate) fn retained(&self) -> &RetainedLayers {
    &self.retained
  }

  pub(crate) fn retained_mut(&mut self) -> &mut RetainedLayers {
    &mut self.retained
  }
}
