// SPDX-License-Identifier: Apache-2.0

//! Options controlling [`crate::Config::render`].

/// Options controlling rendering (HOCON analogue: `ConfigRenderOptions`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(clippy::struct_excessive_bools, reason = "each option is independent of the others")]
pub struct RenderOptions {
  pub(crate) origin_comments: bool,
  pub(crate) formatted: bool,
  pub(crate) json: bool,
  pub(crate) show_env_variable_values: bool,
}

impl RenderOptions {
  /// Creates options for strict JSON on one line.
  pub fn concise() -> Self {
    Self { origin_comments: false, formatted: false, ..Self::default() }
  }

  /// Sets whether a comment names the origin of each field and list element. Only formatted text has them.
  ///
  /// JSON has no comments, so a strict JSON parser refuses text that has them.
  pub fn with_origin_comments(mut self, origin_comments: bool) -> Self {
    self.origin_comments = origin_comments;
    self
  }

  /// Sets whether the text is indented, with each field and list element on its own line.
  pub fn with_formatted(mut self, formatted: bool) -> Self {
    self.formatted = formatted;
    self
  }

  /// Sets whether the text keeps to JSON syntax. Otherwise it is HOCON with quotes only where they are needed.
  pub fn with_json(mut self, json: bool) -> Self {
    self.json = json;
    self
  }

  /// Sets whether a value taken from an environment variable is shown. Otherwise `"<env variable>"` stands for it.
  ///
  /// A string that joins such a value with other text keeps the origin of its first part, so it can still show it.
  pub fn with_show_env_variable_values(mut self, show: bool) -> Self {
    self.show_env_variable_values = show;
    self
  }
}

impl Default for RenderOptions {
  /// Formatted JSON syntax with origin comments, showing every value.
  fn default() -> Self {
    Self { origin_comments: true, formatted: true, json: true, show_env_variable_values: true }
  }
}
