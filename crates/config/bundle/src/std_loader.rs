// SPDX-License-Identifier: Apache-2.0

//! Configuration files that a caller names.

use alloc::{format, string::ToString};
use std::{ffi::OsStr, path::Path};

use fraktor_config_adaptor_std::FsIncludeResolver;
use fraktor_config_domain::include::{FileSelection, IncludeFormat};
use fraktor_config_kernel::{include::IncludeOptions, value::Origin, Config, ConfigError};
use fraktor_config_port::{IncludeError, IncludeKind, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax};

use crate::ParseOptions;

/// Parses the file at `path`, whatever its extension is.
pub(crate) fn parse_exact(path: &Path, options: &ParseOptions) -> Result<Config, ConfigError> {
  parse(path, options, false)
}

/// Parses the files that the basename `path` stands for, and lets the last one win.
pub(crate) fn parse_any_syntax(path: &Path, options: &ParseOptions) -> Result<Config, ConfigError> {
  parse(path, options, true)
}

fn file_request(name: &str, any_syntax: bool, syntax: Option<SourceSyntax>) -> IncludeRequest {
  let syntax = syntax.map(|syntax| match syntax {
    | SourceSyntax::Json => IncludeFormat::Json,
    | SourceSyntax::Conf => IncludeFormat::Conf,
  });
  let (target, formats) = match FileSelection::decide(name.as_bytes(), any_syntax, syntax) {
    | FileSelection::Exact(IncludeFormat::Json) => (name.to_string(), (SourceSyntax::Json, None)),
    | FileSelection::Exact(IncludeFormat::Conf) => (name.to_string(), (SourceSyntax::Conf, None)),
    | FileSelection::Append(IncludeFormat::Json) => (format!("{name}.json"), (SourceSyntax::Json, None)),
    | FileSelection::Append(IncludeFormat::Conf) => (format!("{name}.conf"), (SourceSyntax::Conf, None)),
    | FileSelection::JsonThenConf => (name.to_string(), (SourceSyntax::Json, Some(SourceSyntax::Conf))),
  };
  IncludeRequest::new("", target, IncludeKind::File, false, formats)
}

fn parse(path: &Path, options: &ParseOptions, any_syntax: bool) -> Result<Config, ConfigError> {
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
    let request = file_request(name, any_syntax, options.syntax);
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
