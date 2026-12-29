// SPDX-License-Identifier: Apache-2.0

//! Configuration files that a caller names.

use alloc::{
  format,
  string::{String, ToString},
};
use std::{ffi::OsStr, path::Path};

use fraktor_config_adaptor_std::FsIncludeResolver;
use fraktor_config_kernel::{
  include::{request_for, IncludeOptions},
  value::Origin,
  Config, ConfigError,
};
use fraktor_config_port::{IncludeError, IncludeKind, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax};

use crate::ParseOptions;

/// Parses the file at `path`, whatever its extension is.
pub(crate) fn parse_exact(path: &Path, options: &ParseOptions) -> Result<Config, ConfigError> {
  let named = path.extension().is_some_and(|extension| extension == "json");
  let by_name = if named { SourceSyntax::Json } else { SourceSyntax::Conf };
  parse(path, options, |name| (name.to_string(), (options.syntax.unwrap_or(by_name), None)))
}

/// Parses the files that the basename `path` stands for, and lets the last one win.
pub(crate) fn parse_any_syntax(path: &Path, options: &ParseOptions) -> Result<Config, ConfigError> {
  parse(path, options, |name| {
    let formats = request_for("", name, IncludeKind::File, false).formats();
    match (options.syntax, formats) {
      | (None, _) => (name.to_string(), formats),
      | (Some(syntax), (_, None)) => (name.to_string(), (syntax, None)),
      | (Some(SourceSyntax::Json), _) => (format!("{name}.json"), (SourceSyntax::Json, None)),
      | (Some(SourceSyntax::Conf), _) => (format!("{name}.conf"), (SourceSyntax::Conf, None)),
    }
  })
}

/// Reads the target and the formats that `target_of` gives for the name of the file from its directory.
fn parse(
  path: &Path,
  options: &ParseOptions,
  target_of: impl FnOnce(&str) -> (String, (SourceSyntax, Option<SourceSyntax>)),
) -> Result<Config, ConfigError> {
  let failure = |reason: &str| ConfigError::Include {
    origin: Origin::from_file(&path.to_string_lossy()),
    reason: reason.to_string(),
  };
  let unreadable = |error: IncludeError| failure(error.reason());
  let name = path.file_name().and_then(OsStr::to_str).ok_or_else(|| failure("the path has no Unicode file name"))?;
  let directory = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
  let mut parsed = None;
  if !matches!(directory.try_exists(), Ok(false)) {
    let resolver = FsIncludeResolver::new(directory).map_err(unreadable)?;
    // The caller chose this file, so a link may lead anywhere. The limit is for the files that it includes.
    let unlimited = resolver.clone().allow_outside_root();
    let (target, formats) = target_of(name);
    let request = IncludeRequest::new("", target, IncludeKind::File, false, formats);
    let outcome = unlimited.resolve(&request).map_err(unreadable)?;
    let inside_only = options.include.path_policy() == IncludeOptions::new().path_policy();
    let resolver = if inside_only { resolver } else { unlimited };
    if let IncludeOutcome::Found(sources) = outcome {
      for source in sources {
        let upper = Config::parse_source(&source, &resolver, options.include)?;
        parsed = Some(match parsed {
          | Some(lower) => upper.with_fallback(&lower),
          | None => upper,
        });
      }
    }
  }
  match parsed {
    | Some(config) => Ok(config),
    | None if options.allow_missing => Ok(Config::empty()),
    | None => Err(failure("the file does not exist")),
  }
}
