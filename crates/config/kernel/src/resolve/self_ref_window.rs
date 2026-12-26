// SPDX-License-Identifier: Apache-2.0

//! Window of a merge-stack layer that is being evaluated (#1015).

use alloc::vec::Vec;

use fraktor_config_domain::resolve::{LayerWindow, OpenWindow, WindowAlias};

use crate::{
  resolve::RetainedLayers,
  value::{ConfigPath, ConfigValue, Unresolved},
};

/// What a self-reference to `path` may read while a layer of the merge stack there is evaluated.
#[derive(Debug, Clone)]
pub(crate) struct SelfRefWindow {
  key: OpenWindow,
  path: ConfigPath,
  /// The layer that is evaluated.
  definition: ConfigValue,
  window: LayerWindow,
  /// The layers that `window` selects.
  layers: Vec<ConfigValue>,
  /// Whether the field has the value of the substitution that is its definition.
  alias: WindowAlias,
  /// Results found while this window was the innermost one. They may have looked backward in it, so
  /// they hold until it closes.
  retained: RetainedLayers,
}

impl SelfRefWindow {
  /// Opens the window of the layer at `index` of `stack` inside `windows`. `path_id` identifies
  /// `path`. The key of the new window equals that of an outer one exactly when both belong to the
  /// same definition of the same field.
  pub(crate) fn open(
    windows: &[Self],
    path_id: u32,
    path: &ConfigPath,
    window: LayerWindow,
    stack: &[ConfigValue],
    index: usize,
  ) -> Self {
    let layers = match window {
      | LayerWindow::Below(below) => stack[below.start()..below.end()].to_vec(),
      | LayerWindow::Unwindowed | LayerWindow::Closed => Vec::new(),
    };
    let definition = stack[index].clone();
    let same = windows.iter().position(|outer| {
      outer.path == *path
        && outer.window == window
        && outer.definition.is_same_occurrence(&definition)
        && outer.layers == layers
    });
    // The position of the first window of a definition identifies the definition.
    let definition_id = u32::try_from(same.unwrap_or(windows.len())).unwrap_or(u32::MAX);
    let key = OpenWindow::new(path_id, definition_id);
    Self {
      key,
      path: path.clone(),
      definition,
      window,
      layers,
      alias: WindowAlias::Separate,
      retained: RetainedLayers::default(),
    }
  }

  /// Decides whether the definition is an alias. `is_hidden` tells whether a later definition in this
  /// stack has a value. The innermost of `windows` at the same path led here.
  pub(crate) fn with_alias(mut self, windows: &[Self], is_hidden: bool) -> Self {
    let is_substitution = matches!(self.definition, ConfigValue::Unresolved(Unresolved::Substitution { .. }));
    let outer = Self::innermost(windows, &self.path).map(|outer| windows[outer].alias);
    self.alias = WindowAlias::decide(is_substitution, is_hidden, outer);
    self
  }

  /// Returns the index of the innermost of `windows` at exactly `path`.
  pub(crate) fn innermost(windows: &[Self], path: &ConfigPath) -> Option<usize> {
    windows.iter().rposition(|window| window.path == *path)
  }

  pub(crate) fn key(&self) -> OpenWindow {
    self.key
  }

  pub(crate) fn path(&self) -> &ConfigPath {
    &self.path
  }

  pub(crate) fn window(&self) -> LayerWindow {
    self.window
  }

  pub(crate) fn alias(&self) -> WindowAlias {
    self.alias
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
