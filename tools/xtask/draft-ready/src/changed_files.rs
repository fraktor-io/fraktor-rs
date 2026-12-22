// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeSet;

use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangedFiles {
  Known(BTreeSet<String>),
  Unknown,
}

impl ChangedFiles {
  pub fn from_pr(pr: &Value) -> Self {
    let Some(files) = pr.get("files") else {
      return Self::Unknown;
    };
    let Some(total) = files["totalCount"].as_u64() else {
      return Self::Unknown;
    };
    let Some(nodes) = files["nodes"].as_array() else {
      return Self::Unknown;
    };
    if total != nodes.len() as u64 {
      return Self::Unknown;
    }
    let mut paths = BTreeSet::new();
    for node in nodes {
      let Some(path) = node["path"].as_str().filter(|p| !p.is_empty()) else {
        return Self::Unknown;
      };
      paths.insert(path.to_owned());
    }
    Self::Known(paths)
  }
}

#[derive(Clone, Debug, Default)]
pub struct ReadyFiles {
  ready_count: usize,
  any_unknown: bool,
  paths: BTreeSet<String>,
}

impl ReadyFiles {
  pub fn record(&mut self, files: &ChangedFiles) {
    self.ready_count += 1;
    match files {
      | ChangedFiles::Known(paths) => self.paths.extend(paths.iter().cloned()),
      | ChangedFiles::Unknown => self.any_unknown = true,
    }
  }

  pub fn overlaps(&self, draft: &ChangedFiles) -> bool {
    if self.ready_count == 0 {
      return false;
    }
    if self.any_unknown {
      return true;
    }
    match draft {
      | ChangedFiles::Known(draft_paths) => !draft_paths.is_disjoint(&self.paths),
      | ChangedFiles::Unknown => true,
    }
  }
}
