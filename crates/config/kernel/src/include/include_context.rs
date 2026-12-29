// SPDX-License-Identifier: Apache-2.0

//! The documents that one load has open, and the way from an `include` statement to the text it stands for.

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_config_domain::{
  include::{IncludeBudget, IncludeFinding, IncludePathPolicy, PathVerdict, TargetBase, UrlRule, UrlVerdict},
  resolve::{VisitError, VisitStack},
};
use fraktor_config_port::{ConfigSource, IncludeKind, IncludeOutcome, IncludeRequest, IncludeResolver};

use crate::{
  config_error::ConfigError,
  include::IncludeOptions,
  parse::{IncludeResource, IncludeStatement},
  value::Origin,
};

/// What all documents of one load share.
pub(crate) struct IncludeContext<'a> {
  resolver: &'a dyn IncludeResolver,
  path_policy: IncludePathPolicy,
  budget: IncludeBudget,
  /// The number that stands in `open` for the name of a document.
  numbers: BTreeMap<String, u32>,
  /// The documents that are being read, each one included by the one before it.
  open: VisitStack,
}

impl<'a> IncludeContext<'a> {
  /// Starts the load of `root`.
  pub(crate) fn new(
    root: &ConfigSource,
    resolver: &'a dyn IncludeResolver,
    options: IncludeOptions,
  ) -> Result<Self, ConfigError> {
    let mut context = Self {
      resolver,
      path_policy: options.path_policy(),
      budget: IncludeBudget::new(options.max_depth(), options.max_bytes()),
      numbers: BTreeMap::new(),
      open: VisitStack::new(VisitStack::MAX_CAPACITY),
    };
    context.visit(root.origin(), &Origin::new(root.origin(), 0))?;
    Ok(context)
  }

  /// Reads the documents that the statement at `origin` stands for. There is none when an optional target is missing.
  pub(crate) fn find(&self, statement: &IncludeStatement, origin: &Origin) -> Result<Vec<ConfigSource>, ConfigError> {
    let failure = |reason: String| ConfigError::Include { origin: origin.clone(), reason };
    let kind = match statement.resource {
      | IncludeResource::Heuristic if UrlRule::judge(statement.name.as_bytes()) != UrlVerdict::Refused => {
        return Err(failure(format!("the URL '{}' cannot be included", statement.name)));
      },
      | IncludeResource::Heuristic => IncludeKind::Heuristic,
      | IncludeResource::File => IncludeKind::File,
      | IncludeResource::Classpath => return Err(failure("include classpath() is not supported".to_string())),
      | IncludeResource::Url => return Err(failure("include url() is not supported".to_string())),
    };
    let target = self
      .target_path(&statement.name, kind, origin.description())
      .map_err(|verdict| ConfigError::IncludeDenied { origin: origin.clone(), verdict })?;
    let request = IncludeRequest::new(origin.description(), target.as_str(), kind, statement.required);
    let sources = match self.resolver.resolve(&request) {
      | Ok(IncludeOutcome::Found(sources)) => sources,
      | Ok(IncludeOutcome::Missing) => Vec::new(),
      | Err(error) => return Err(failure(format!("the include '{target}' cannot be read: {error}"))),
    };
    match IncludeFinding::decide(sources.len(), statement.required) {
      | IncludeFinding::Documents | IncludeFinding::EmptyObject => Ok(sources),
      | IncludeFinding::Failure => Err(failure(format!("the required include '{target}' was not found"))),
    }
  }

  /// The path of `name` below the base root. Only a name without `file()` is relative to the directory of the
  /// includer (`HOCON.md:1152-1156,1179-1182`).
  fn target_path(&self, name: &str, kind: IncludeKind, includer: &str) -> Result<String, PathVerdict> {
    let verdict = IncludePathPolicy::InsideRoot.judge(name.as_bytes());
    let target = match TargetBase::decide(verdict, kind == IncludeKind::File) {
      | TargetBase::Nowhere => return Err(verdict),
      | TargetBase::Root => name.to_string(),
      | TargetBase::Includer => {
        let directory = includer.rfind('/').map_or("", |slash| &includer[..=slash]);
        [directory, name].concat()
      },
    };
    match self.path_policy.judge(target.as_bytes()) {
      | PathVerdict::Accepted => Ok(target),
      | refused => Err(refused),
    }
  }

  /// Begins to read `source`, which the statement at `origin` includes.
  pub(crate) fn open(&mut self, source: &ConfigSource, origin: &Origin) -> Result<(), ConfigError> {
    self.visit(source.origin(), origin)?;
    if self.budget.enter().is_err() {
      return Err(exceeded(origin, self.budget.max_depth().into()));
    }
    if self.budget.consume(source.text().len() as u64).is_err() {
      return Err(exceeded(origin, self.budget.max_bytes()));
    }
    Ok(())
  }

  /// Ends the document that was opened last.
  pub(crate) fn close(&mut self) {
    let left = self.budget.leave();
    debug_assert!(left.is_ok());
    self.open.pop();
  }

  fn visit(&mut self, name: &str, origin: &Origin) -> Result<(), ConfigError> {
    let next = u32::try_from(self.numbers.len()).unwrap_or(u32::MAX);
    let number = *self.numbers.entry(name.to_string()).or_insert(next);
    self.open.push(number).map_err(|error| match error {
      | VisitError::Cycle => ConfigError::IncludeCycle { origin: origin.clone(), chain: self.cycle_chain(number) },
      | VisitError::DepthExceeded => exceeded(origin, self.open.capacity() as u64 - 1),
    })
  }

  /// The names of the open documents from the one with `number` on, and that one once more.
  fn cycle_chain(&self, number: u32) -> Vec<String> {
    let open = self.open.as_slice();
    let start = open.iter().position(|&entry| entry == number).unwrap_or(0);
    let name_of =
      |wanted: &u32| self.numbers.iter().find(|(_, number)| *number == wanted).map(|(name, _)| name.clone());
    open[start..].iter().chain([&number]).filter_map(name_of).collect()
  }
}

fn exceeded(origin: &Origin, limit: u64) -> ConfigError {
  ConfigError::IncludeBudgetExceeded { origin: origin.clone(), limit }
}
