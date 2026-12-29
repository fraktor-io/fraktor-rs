// SPDX-License-Identifier: Apache-2.0

//! Source origin metadata attached to configuration values and parse errors.

use alloc::{
  format,
  string::{String, ToString},
  sync::Arc,
  vec::Vec,
};
use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  hash::{Hash, Hasher},
  slice::from_ref,
};

use fraktor_config_domain::include::UrlRule;

/// Most sources that a merged origin lists, so that repeated merges keep it small.
const MAX_MERGED_SOURCES: usize = 32;

/// What an [`Origin`] names.
#[derive(Debug, PartialEq, Eq, Hash)]
enum OriginSource {
  Named(String),
  File(String),
  Resource { description: String, name: String, url: Option<String> },
  Url(String),
  EnvVariables(String),
  Merged { description: String, origins: Vec<Origin> },
}

/// Source location metadata (HOCON analogue: `ConfigOrigin`).
#[derive(Debug, Clone, Eq)]
pub struct Origin {
  source: Arc<OriginSource>,
  line: usize,
  /// Breaks ties in field visitation order within one line. Origin identity remains source and line.
  offset: usize,
}

impl Origin {
  /// Creates an origin with description and 1-based line number (`0` when unspecified).
  pub fn new(description: &str, line: usize) -> Self {
    Self { source: Arc::new(OriginSource::Named(description.to_string())), line, offset: 0 }
  }

  /// Creates the origin of a file, which its path describes.
  pub fn from_file(path: &str) -> Self {
    Self { source: Arc::new(OriginSource::File(path.to_string())), line: 0, offset: 0 }
  }

  /// Creates the origin of a named resource, together with the URL that it was read from.
  pub fn from_resource(name: &str, url: Option<&str>) -> Self {
    let description = url.map_or_else(|| name.to_string(), |url| format!("{name} @ {url}"));
    let source = OriginSource::Resource { description, name: name.to_string(), url: url.map(String::from) };
    Self { source: Arc::new(source), line: 0, offset: 0 }
  }

  /// Creates the origin of a document at a URL.
  pub fn from_url(url: &str) -> Self {
    Self { source: Arc::new(OriginSource::Url(url.to_string())), line: 0, offset: 0 }
  }

  /// Creates the origin of a value taken from an environment variable.
  ///
  /// [`RenderOptions::with_show_env_variable_values`](crate::render::RenderOptions::with_show_env_variable_values)
  /// decides whether rendered text shows such a value.
  pub fn env_variables() -> Self {
    Self::from_env("env variables".to_string())
  }

  pub(crate) fn from_env(description: String) -> Self {
    Self { source: Arc::new(OriginSource::EnvVariables(description)), line: 0, offset: 0 }
  }

  /// Returns the origin of a merge, which lists the origins of `winner` and then those of `fallback`, each once.
  pub(crate) fn merged(winner: &Self, fallback: &Self) -> Self {
    let mut origins: Vec<Self> = Vec::new();
    for origin in winner.merged_sources().iter().chain(fallback.merged_sources()) {
      if origins.len() < MAX_MERGED_SOURCES && !origins.contains(origin) {
        origins.push(origin.clone());
      }
    }
    if origins.len() == winner.merged_sources().len() {
      return winner.clone();
    }
    let names: Vec<String> = origins.iter().map(ToString::to_string).collect();
    let description = format!("merge of {}", names.join(","));
    Self { source: Arc::new(OriginSource::Merged { description, origins }), line: 0, offset: 0 }
  }

  fn merged_sources(&self) -> &[Self] {
    match self.source.as_ref() {
      | OriginSource::Merged { origins, .. } => origins,
      | _ => from_ref(self),
    }
  }

  /// Returns the source description, without the line number.
  pub fn description(&self) -> &str {
    match self.source.as_ref() {
      | OriginSource::Named(text)
      | OriginSource::File(text)
      | OriginSource::Url(text)
      | OriginSource::EnvVariables(text) => text,
      | OriginSource::Resource { description, .. } | OriginSource::Merged { description, .. } => description,
    }
  }

  /// Returns the 1-based line number (`0` when unspecified).
  pub fn line(&self) -> usize {
    self.line
  }

  /// Returns the path of the file, which a `file:` URL names too.
  pub fn filename(&self) -> Option<&str> {
    if let OriginSource::File(path) = self.source.as_ref() {
      return Some(path);
    }
    let url = self.url()?;
    let start = UrlRule::file_path_start(url.as_bytes())?;
    Some(&url[start..])
  }

  /// Returns the name of the resource.
  pub fn resource(&self) -> Option<&str> {
    match self.source.as_ref() {
      | OriginSource::Resource { name, .. } => Some(name),
      | _ => None,
    }
  }

  /// Returns the URL of the document. The origin of a file has none, since a relative path depends on the
  /// working directory, which this crate does not know.
  pub fn url(&self) -> Option<&str> {
    match self.source.as_ref() {
      | OriginSource::Url(url) => Some(url),
      | OriginSource::Resource { url, .. } => url.as_deref(),
      | _ => None,
    }
  }

  /// Returns `true` when the value was taken from an environment variable.
  pub fn is_env_variables(&self) -> bool {
    matches!(self.source.as_ref(), OriginSource::EnvVariables(_))
  }

  /// Returns a clone of this origin with an updated line number.
  pub fn with_line(&self, line: usize) -> Self {
    Self { line, ..self.clone() }
  }

  pub(crate) fn at_offset(mut self, offset: usize) -> Self {
    self.offset = offset;
    self
  }

  pub(crate) fn offset(&self) -> usize {
    self.offset
  }
}

impl PartialEq for Origin {
  fn eq(&self, other: &Self) -> bool {
    self.line == other.line && self.source == other.source
  }
}

impl Hash for Origin {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.source.hash(state);
    self.line.hash(state);
  }
}

impl Display for Origin {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    if self.line > 0 {
      write!(f, "{}: {}", self.description(), self.line)
    } else {
      f.write_str(self.description())
    }
  }
}
