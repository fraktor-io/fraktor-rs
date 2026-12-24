// SPDX-License-Identifier: Apache-2.0
//! Filesystem transitive `.qnt` import closure collector reusing `crate::qnt_imports`.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::Path,
};

use super::domain::{is_safe_rel_path, QntClosureError};
use crate::qnt_imports::extract_direct_imports;

/// Collect `root_spec` and every transitively imported `.qnt` file under `repo_root`.
pub(crate) fn collect_qnt_closure(
  repo_root: &Path,
  root_spec: &str,
) -> Result<BTreeMap<String, Vec<u8>>, QntClosureError> {
  if !is_safe_rel_path(root_spec) || !root_spec.ends_with(".qnt") {
    return Err(QntClosureError::ParseFailed {
      path: root_spec.to_owned(),
      detail: "unsafe or non-.qnt repository-relative spec path".to_owned(),
    });
  }
  let mut files = BTreeMap::new();
  let mut visiting = BTreeSet::new();
  visit_qnt(repo_root, root_spec, None, &mut visiting, &mut files)?;
  Ok(files)
}

fn visit_qnt(
  repo_root: &Path,
  rel_path: &str,
  imported_from: Option<&str>,
  visiting: &mut BTreeSet<String>,
  files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), QntClosureError> {
  if files.contains_key(rel_path) {
    return Ok(());
  }
  if !visiting.insert(rel_path.to_owned()) {
    return Err(QntClosureError::CyclicImport { path: rel_path.to_owned() });
  }

  let full_path = repo_root.join(rel_path);
  let bytes = match fs::read(&full_path) {
    | Ok(bytes) => bytes,
    | Err(err) if err.kind() == io::ErrorKind::NotFound => {
      visiting.remove(rel_path);
      return match imported_from {
        | Some(parent) => {
          Err(QntClosureError::MissingImport { from_spec: parent.to_owned(), missing: rel_path.to_owned() })
        },
        | None => Err(QntClosureError::MissingRoot { spec: rel_path.to_owned() }),
      };
    },
    | Err(err) => {
      visiting.remove(rel_path);
      return Err(QntClosureError::Unreadable { path: rel_path.to_owned(), detail: err.to_string() });
    },
  };

  let source = match std::str::from_utf8(&bytes) {
    | Ok(text) => text,
    | Err(err) => {
      visiting.remove(rel_path);
      return Err(QntClosureError::Unreadable { path: rel_path.to_owned(), detail: format!("invalid UTF-8: {err}") });
    },
  };

  let imports = match extract_direct_imports(rel_path, source) {
    | Ok(imports) => imports,
    | Err(detail) => {
      visiting.remove(rel_path);
      return Err(QntClosureError::ParseFailed { path: rel_path.to_owned(), detail });
    },
  };

  for target in imports {
    visit_qnt(repo_root, &target, Some(rel_path), visiting, files)?;
  }

  visiting.remove(rel_path);
  files.insert(rel_path.to_owned(), bytes);
  Ok(())
}
