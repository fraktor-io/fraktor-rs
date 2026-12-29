// SPDX-License-Identifier: Apache-2.0

//! What [`ConfigFactory::load_with`](crate::ConfigFactory::load_with) reads.

use std::path::PathBuf;

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};

use crate::{std_loader, ParseOptions};

/// Where a load finds the application, and which variables of the environment it uses.
#[derive(Debug, Clone, Default)]
pub struct LoadOptions {
  application_file: Option<PathBuf>,
  directory: PathBuf,
  parse: ParseOptions,
  pub(crate) resolve: ResolveOptions,
  pub(crate) override_with_env_vars: bool,
}

impl LoadOptions {
  /// Creates options that read `application.json` and `application.conf` from the working directory and ignore the
  /// `CONFIG_FORCE_` variables.
  pub fn new() -> Self {
    Self::default()
  }

  /// Reads the application from `file` in place of the directory (HOCON analogue: the property `config.file`).
  ///
  /// The load fails when there is no such file.
  #[must_use]
  pub fn application_file(self, file: impl Into<PathBuf>) -> Self {
    Self { application_file: Some(file.into()), ..self }
  }

  /// Reads `application.json` and `application.conf` from `directory`.
  #[must_use]
  pub fn directory(self, directory: impl Into<PathBuf>) -> Self {
    Self { directory: directory.into(), ..self }
  }

  /// Sets how the application is parsed.
  #[must_use]
  pub fn parse_options(self, parse: ParseOptions) -> Self {
    Self { parse, ..self }
  }

  /// Sets how all layers together are resolved. The references alone always have to resolve.
  #[must_use]
  pub fn resolve_options(self, resolve: ResolveOptions) -> Self {
    Self { resolve, ..self }
  }

  /// Sets whether the `CONFIG_FORCE_` variables of the process override every other layer.
  ///
  /// The HOCON analogue is the system property `config.override_with_env_vars`. See
  /// [`Config::from_env_overrides`] for the names.
  #[must_use]
  pub fn override_with_env_vars(self, override_with_env_vars: bool) -> Self {
    Self { override_with_env_vars, ..self }
  }

  pub(crate) fn read_application(&self) -> Result<Config, ConfigError> {
    match &self.application_file {
      | Some(file) => std_loader::parse_exact(file, &self.parse.allow_missing(false)),
      | None => std_loader::parse_any_syntax(&self.directory.join("application"), &self.parse),
    }
  }
}
