// SPDX-License-Identifier: Apache-2.0

//! The layers of a loaded configuration.

use alloc::{format, string::String, vec::Vec};
#[cfg(feature = "std")]
use std::path::Path;

#[cfg(feature = "std")]
use fraktor_config_adaptor_std::StdEnvProvider;
use fraktor_config_kernel::{resolve::ResolveOptions, value::Origin, Config, ConfigError};
use fraktor_config_port::EnvProvider;

#[cfg(feature = "std")]
use crate::{std_loader, LoadOptions, ParseOptions};

/// Loads the configuration of an application over the references of its modules (HOCON analogue: `ConfigFactory`).
///
/// The JVM library `config` v1.4.9 looks for every `reference.conf` on the class path. Here each module gives its text
/// to [`register_reference`](Self::register_reference), and the one that was registered first wins.
///
/// All references together have to resolve without the application. The application then overrides what they define,
/// also where one of their substitutions reads it.
#[derive(Debug, Clone, Default)]
pub struct ConfigFactory {
  /// The name of each module and its text.
  references: Vec<(String, String)>,
}

impl ConfigFactory {
  /// Creates a factory without references.
  pub fn new() -> Self {
    Self::default()
  }

  /// Adds the reference configuration of `module`, below the ones that are registered already.
  ///
  /// A load parses `text`, and an error then names `module`. The text cannot have `include` statements.
  #[must_use]
  pub fn register_reference(mut self, module: impl Into<String>, text: impl Into<String>) -> Self {
    self.references.push((module.into(), text.into()));
    self
  }

  /// Puts `application`, which is parsed and not resolved, over the references and resolves the result.
  ///
  /// This reads no environment variables. The HOCON analogue is `ConfigFactory.load(Config)`.
  ///
  /// # Errors
  ///
  /// Fails when a reference cannot be parsed, as [`Config::parse_str`] does, and when the references without the
  /// application or all layers together cannot be resolved, as [`Config::resolve`] does.
  pub fn layer(&self, application: &Config) -> Result<Config, ConfigError> {
    self.resolve_layers(application, ResolveOptions::new(), None)
  }

  /// Loads `application.json` and `application.conf` from the working directory over the references.
  ///
  /// # Errors
  ///
  /// Fails as [`load_with`](Self::load_with) does.
  #[cfg(feature = "std")]
  pub fn load(&self) -> Result<Config, ConfigError> {
    self.load_with(&LoadOptions::new())
  }

  /// Loads the application that `options` name over the references.
  ///
  /// The `CONFIG_FORCE_` variables come before both when [`LoadOptions::override_with_env_vars`] is on. A substitution
  /// that no layer has a value for reads the environment of the process.
  ///
  /// # Errors
  ///
  /// Fails as [`layer`](Self::layer) and [`parse_file_with`](Self::parse_file_with) do. An
  /// [application file](LoadOptions::application_file) has to exist.
  #[cfg(feature = "std")]
  pub fn load_with(&self, options: &LoadOptions) -> Result<Config, ConfigError> {
    let application = options.read_application()?;
    let upper = if options.override_with_env_vars {
      Config::from_env_overrides(&StdEnvProvider)?.with_fallback(&application)
    } else {
      application
    };
    self.resolve_layers(&upper, options.resolve, Some(&StdEnvProvider))
  }

  /// Parses the file at `path` with the default [`ParseOptions`], and does not resolve it.
  ///
  /// # Errors
  ///
  /// Fails as [`parse_file_with`](Self::parse_file_with) does.
  #[cfg(feature = "std")]
  pub fn parse_file(path: impl AsRef<Path>) -> Result<Config, ConfigError> {
    Self::parse_file_with(path, &ParseOptions::new())
  }

  /// Parses the file at `path` and every document that it includes, and does not resolve it.
  ///
  /// The extension `.json` stands for JSON, and every other name for HOCON. Included documents have to lie below the
  /// directory of the file.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::Include`] when the file cannot be read, or when it does not exist and `options` ask for
  /// it. Fails as [`Config::parse_source`] does for the text.
  #[cfg(feature = "std")]
  pub fn parse_file_with(path: impl AsRef<Path>, options: &ParseOptions) -> Result<Config, ConfigError> {
    std_loader::parse_exact(path.as_ref(), options)
  }

  /// Parses the files that `basename` stands for with the default [`ParseOptions`], and does not resolve them.
  ///
  /// # Errors
  ///
  /// Fails as [`parse_file_any_syntax_with`](Self::parse_file_any_syntax_with) does.
  #[cfg(feature = "std")]
  pub fn parse_file_any_syntax(basename: impl AsRef<Path>) -> Result<Config, ConfigError> {
    Self::parse_file_any_syntax_with(basename, &ParseOptions::new())
  }

  /// Parses `basename.json` and `basename.conf` as far as they exist, and lets the second one win.
  ///
  /// A `basename` that ends in `.json` or `.conf` stands for that file alone.
  ///
  /// # Errors
  ///
  /// Fails as [`parse_file_with`](Self::parse_file_with) does. A file is missing only when none of the names exists.
  #[cfg(feature = "std")]
  pub fn parse_file_any_syntax_with(basename: impl AsRef<Path>, options: &ParseOptions) -> Result<Config, ConfigError> {
    std_loader::parse_any_syntax(basename.as_ref(), options)
  }

  /// Puts `upper` over the references and resolves the result.
  fn resolve_layers(
    &self,
    upper: &Config,
    options: ResolveOptions,
    env: Option<&dyn EnvProvider>,
  ) -> Result<Config, ConfigError> {
    let resolve = |config: &Config, options| match env {
      | Some(env) => config.resolve_with_env(options, env),
      | None => config.resolve_with(options),
    };
    let references = self.merge_references()?;
    // Only a check. The substitutions of the references read `upper` first, as config v1.4.9 has it (README.md:273-285).
    resolve(&references, ResolveOptions::new())?;
    resolve(&upper.with_fallback(&references), options)
  }

  /// All references in one tree, which is not resolved.
  fn merge_references(&self) -> Result<Config, ConfigError> {
    self.references.iter().try_fold(Config::empty(), |merged, (module, text)| {
      let origin = Origin::new(&format!("reference.conf of {module}"), 1);
      Ok(merged.with_fallback(&Config::parse_str_with_origin(text, &origin)?))
    })
  }
}
