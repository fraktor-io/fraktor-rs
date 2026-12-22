use std::path::Path;

use crate::{
  cargo_targets, check_context::CheckContext, layout::Layout, position::Position, remediation::Remediation, rule::Rule,
  sink::Sink, source_file::SourceFile, workspace::Workspace,
};

/// Forbids runnable examples inside a crate's `examples` directory.
/// Ported from the old `module-examples-lint` (`module_examples_forbid`).
pub(crate) struct ModuleExamples;

impl Rule for ModuleExamples {
  fn id(&self) -> &'static str {
    "module-examples"
  }

  fn help(&self) -> &'static str {
    "Move runnable examples out of crate-local `examples/` into `examples/examples/<example-name>.rs` (`fraktor-examples` crate), update workspace references directly, and do not add suppression comments."
  }

  fn check(&self, file: &SourceFile, cx: &CheckContext<'_>, sink: &mut Sink) {
    let (crates_dir, message, help) = match cx.layout {
      | Layout::Legacy => (
        "modules",
        "modules/**/examples 配下に runnable example を置いてはいけません。example は `showcases/std/<example-name>/main.rs` へ移動してください",
        "Move runnable examples out of `modules/<crate>/examples/` into `showcases/std/<example-name>/main.rs`, update references directly, and do not add suppression comments.",
      ),
      | Layout::Ng => (
        "crates",
        "crates/**/examples 配下に runnable example を置いてはいけません。example はワークスペース直下の `examples/examples/<example-name>.rs`（`fraktor-examples` クレート）へ移動してください",
        self.help(),
      ),
    };
    if !is_example_file(file.path(), crates_dir, cx.workspace) {
      return;
    }
    // 旧 lint はアイテムを訪れたときに報告した。アイテムの無いファイルには出さない。
    let Some(ast) = file.ast() else {
      return;
    };
    if ast.items.is_empty() {
      return;
    }
    sink.report_with_help(Position::START, message, Remediation::from_non_empty(help));
  }
}

/// `<crates_dir>/<crate>/examples/<file>` for a crate at any depth under `<crates_dir>`.
fn is_example_file(path: &Path, crates_dir: &str, workspace: &Workspace) -> bool {
  if path.extension().is_none_or(|extension| extension != "rs") {
    return false;
  }

  if path.components().any(|component| component.as_os_str() == "target") {
    return false;
  }

  if crates_dir == "crates"
    && let Some(crate_dir) = cargo_targets::crate_dir(path)
    && let Ok(targets) = workspace.cargo_targets(&crate_dir).as_ref()
    && let Some(pkg) = targets.package_for_path(path)
  {
    let ws_crates = targets.workspace_root.join("crates");
    let under_crates = (pkg.dir.starts_with(&ws_crates) && pkg.dir != ws_crates)
      || pkg.dir.components().any(|c| c.as_os_str() == "crates");
    let canon = workspace.canonical_key(path);
    if let Ok(rel) = canon.strip_prefix(&pkg.dir) {
      if under_crates {
        let mut parts = rel.components();
        return parts.next().is_some_and(|c| c.as_os_str() == "examples") && parts.next().is_some();
      }
      if !rel.components().any(|c| c.as_os_str() == "crates") {
        return false;
      }
    }
  }

  let components: Vec<&str> = path.components().filter_map(|c| c.as_os_str().to_str()).collect();
  let Some(crates_idx) = components.iter().rposition(|&c| c == crates_dir) else {
    return false;
  };
  let after_crates = &components[crates_idx + 1..];
  let Some(ex_offset) = after_crates.iter().position(|&c| c == "examples") else {
    return false;
  };
  if ex_offset == 0 || ex_offset + 1 >= after_crates.len() {
    return false;
  }
  !after_crates[..ex_offset].iter().any(|&seg| matches!(seg, "src" | "tests" | "benches" | "examples"))
}
