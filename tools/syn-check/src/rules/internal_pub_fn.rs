// SPDX-License-Identifier: Apache-2.0

//! Forbids `pub fn` (and `pub async fn` / `pub const fn` / `pub unsafe fn`)
//! items inside internal or non-facade production modules that have zero
//! production (non-test) callers across the workspace (#214).

pub(crate) mod caller_index;

use std::{
  collections::HashSet,
  fs,
  path::{Path, PathBuf},
};

use syn::{ImplItem, Item, ItemFn, ItemImpl, ItemMod, Visibility};

use crate::{
  ast,
  check_context::CheckContext,
  paths,
  position::Position,
  pub_api::{has_cfg_test, impl_target_ident},
  remediation::Remediation,
  rule::Rule,
  sink::Sink,
  source_file::SourceFile,
};

use caller_index::{Candidate, FnKind, canonical_path};

const SCAN_ERROR_HELP: &str = "Resolve the file I/O or directory scan error reported above so caller indexing can complete and verify whether this `pub fn` has production callers.";

/// Flags `pub fn` helpers in internal / non-facade production modules with zero
/// non-test callers across the workspace (#214).
pub(crate) struct InternalPubFn;

impl Rule for InternalPubFn {
  fn id(&self) -> &'static str {
    "internal-pub-fn"
  }

  fn help(&self) -> &'static str {
    "Remove the unused/test-only `pub fn` and test through the public production boundary or a `*_test.rs` module, or narrow its visibility to `pub(crate)` or private if only used internally; do not add suppression comments."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    if paths::is_test_or_build_output(file.path()) || paths::is_bench_or_example(file.path()) {
      return;
    }
    let Some(ast) = file.ast() else {
      return;
    };
    if has_cfg_test(&ast.attrs) {
      return;
    }

    let path_is_internal = is_internal_module_path(file.path());
    let crate_dir = find_crate_root(file.path());
    let is_bin_target = is_bin_source(file.path());
    let exported = if !path_is_internal && !is_bin_target {
      crate_dir.as_deref().and_then(|dir| cx.workspace.exported_locations(dir))
    } else {
      None
    };

    let canonical_file = canonical_path(file.path());
    let mut candidates = Vec::new();
    collect_candidates(
      &ast.items,
      &canonical_file,
      path_is_internal,
      exported.as_deref(),
      is_bin_target,
      &mut candidates,
    );

    if candidates.is_empty() {
      return;
    }

    let scan_root = crate_dir.as_deref().or_else(|| find_src_parent(file.path()));
    let crate_index = match scan_root.map(|root| cx.workspace.crate_caller_index(root)) {
      | Some(Ok(index)) => Some(index),
      | Some(Err(err)) => {
        sink.report_with_help(
          candidates[0].0,
          format!("cannot verify `internal-pub-fn` callers: {err}"),
          Remediation::from_non_empty(SCAN_ERROR_HELP),
        );
        return;
      },
      | None => None,
    };
    let mut workspace_index = None;
    let workspace_root = crate_dir.as_deref().and_then(find_workspace_root);

    for (pos, candidate) in candidates {
      if crate_index.as_ref().is_some_and(|index| index.has_external_caller(&candidate)) {
        continue;
      }
      if let Some(ws_root) = workspace_root.as_deref() {
        let ws_index = match workspace_index.as_ref() {
          | Some(index) => index,
          | None => match cx.workspace.workspace_caller_index(ws_root) {
            | Ok(index) => workspace_index.insert(index),
            | Err(err) => {
              sink.report_with_help(
                pos,
                format!("cannot verify `internal-pub-fn` callers: {err}"),
                Remediation::from_non_empty(SCAN_ERROR_HELP),
              );
              return;
            },
          },
        };
        if ws_index.has_external_caller(&candidate) {
          continue;
        }
      }
      let display_name = candidate.kind.display_name();
      sink.report(
        pos,
        format!(
          "`pub fn {display_name}` in internal module has zero production callers across the workspace; \
           remove this test-only `pub fn` and test via the production boundary or a crate-internal \
           `#[cfg(test)]` / `*_test.rs` module (or narrow visibility to `pub(crate)` if genuinely needed \
           only inside the crate)"
        ),
      );
    }
  }
}

fn collect_candidates(
  items: &[Item],
  canonical_file: &Path,
  in_internal: bool,
  exported: Option<&HashSet<(PathBuf, usize)>>,
  is_bin_target: bool,
  out: &mut Vec<(Position, Candidate)>,
) {
  for item in items {
    if has_cfg_test(ast::item_attrs(item)) {
      continue;
    }
    match item {
      | Item::Fn(item_fn) if matches!(item_fn.vis, Visibility::Public(_)) => {
        maybe_push_free_fn(item_fn, canonical_file, in_internal, exported, is_bin_target, out);
      },
      | Item::Impl(item_impl) if item_impl.trait_.is_none() => {
        collect_impl_candidates(item_impl, canonical_file, in_internal, exported, is_bin_target, out);
      },
      | Item::Mod(ItemMod { ident, content: Some((_, sub_items)), .. }) => {
        let sub_internal = in_internal || ident == "internal";
        collect_candidates(sub_items, canonical_file, sub_internal, exported, is_bin_target, out);
      },
      | _ => {},
    }
  }
}

fn maybe_push_free_fn(
  item_fn: &ItemFn,
  canonical_file: &Path,
  in_internal: bool,
  exported: Option<&HashSet<(PathBuf, usize)>>,
  is_bin_target: bool,
  out: &mut Vec<(Position, Candidate)>,
) {
  let ident_line = item_fn.sig.ident.span().start().line;
  if !is_candidate_location(canonical_file, ident_line, in_internal, exported, is_bin_target) {
    return;
  }
  let pos = ast::decl_start(item_fn);
  out.push((
    pos,
    Candidate {
      file: canonical_file.to_path_buf(),
      start_line: pos.line,
      end_line: ast::end_line(item_fn),
      kind: FnKind::Free { name: item_fn.sig.ident.to_string() },
    },
  ));
}

fn collect_impl_candidates(
  item_impl: &ItemImpl,
  canonical_file: &Path,
  in_internal: bool,
  exported: Option<&HashSet<(PathBuf, usize)>>,
  is_bin_target: bool,
  out: &mut Vec<(Position, Candidate)>,
) {
  let owner = impl_target_ident(&item_impl.self_ty);
  for impl_item in &item_impl.items {
    let ImplItem::Fn(impl_fn) = impl_item else {
      continue;
    };
    if has_cfg_test(&impl_fn.attrs) || !matches!(impl_fn.vis, Visibility::Public(_)) {
      continue;
    }
    let ident_line = impl_fn.sig.ident.span().start().line;
    if !is_candidate_location(canonical_file, ident_line, in_internal, exported, is_bin_target) {
      continue;
    }
    let pos = ast::decl_start(impl_fn);
    let name = impl_fn.sig.ident.to_string();
    let kind = if impl_fn.sig.receiver().is_some() {
      FnKind::Method { owner: owner.clone(), name }
    } else {
      FnKind::AssocFn { owner: owner.clone(), name }
    };
    out.push((
      pos,
      Candidate { file: canonical_file.to_path_buf(), start_line: pos.line, end_line: ast::end_line(impl_fn), kind },
    ));
  }
}

fn is_candidate_location(
  canonical_file: &Path,
  ident_line: usize,
  in_internal: bool,
  exported: Option<&HashSet<(PathBuf, usize)>>,
  is_bin_target: bool,
) -> bool {
  if in_internal {
    return true;
  }
  if is_bin_target {
    return false;
  }
  exported.is_some_and(|set| !set.contains(&(canonical_file.to_path_buf(), ident_line)))
}

/// Whether `path` is `<...>/src/internal.rs` or under `<...>/src/internal/`.
fn is_internal_module_path(path: &Path) -> bool {
  let components: Vec<&str> = path.components().filter_map(|c| c.as_os_str().to_str()).collect();
  components.windows(2).enumerate().any(|(idx, window)| {
    let is_last = idx + 2 == components.len();
    window[0] == "src" && ((window[1] == "internal.rs" && is_last) || (window[1] == "internal" && !is_last))
  })
}

/// Whether `path` is a binary entry point (`src/main.rs` or `src/bin/**`).
fn is_bin_source(path: &Path) -> bool {
  let components: Vec<&str> = path.components().filter_map(|c| c.as_os_str().to_str()).collect();
  components.windows(2).enumerate().any(|(idx, window)| {
    let is_last = idx + 2 == components.len();
    window[0] == "src" && ((window[1] == "main.rs" && is_last) || (window[1] == "bin" && !is_last))
  })
}

/// Walks up from `file` to find the crate directory containing `src/lib.rs`.
fn find_crate_root(file: &Path) -> Option<PathBuf> {
  for ancestor in file.ancestors().skip(1) {
    if ancestor.join("src").join("lib.rs").is_file() {
      return Some(ancestor.to_path_buf());
    }
  }
  None
}

/// Fallback when a fixture has `src/internal/...` without `src/lib.rs`.
fn find_src_parent(file: &Path) -> Option<&Path> {
  for ancestor in file.ancestors().skip(1) {
    if ancestor.file_name().is_some_and(|name| name == "src") {
      return ancestor.parent();
    }
  }
  None
}

/// Walks up from `crate_dir` to find an enclosing Cargo workspace with `crates/`.
fn find_workspace_root(crate_dir: &Path) -> Option<PathBuf> {
  let canonical = canonical_path(crate_dir);
  for ancestor in canonical.ancestors().skip(1) {
    let manifest = ancestor.join("Cargo.toml");
    if manifest.is_file()
      && ancestor.join("crates").is_dir()
      && fs::read_to_string(&manifest).is_ok_and(|text| text.contains("[workspace]"))
    {
      return Some(ancestor.to_path_buf());
    }
  }
  None
}

/// Whether a crate directory under `crates/` is a testkit crate.
pub(crate) fn is_testkit_crate_dir(dir: &Path) -> bool {
  dir
    .file_name()
    .and_then(|name| name.to_str())
    .is_some_and(|name| name.ends_with("-testkit") || name.contains("-testkit-"))
}
