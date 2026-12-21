// SPDX-License-Identifier: Apache-2.0
//! Single-target Lean 4.36 module DAG runner against a read-only shared Layer 1 store (#2129).

use std::{
  env,
  ffi::OsString,
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use lean_layer1::{collect_lean_paths, Layer1Paths};

use super::targets::{LocalModule, Res};

const ALLOWED_AXIOMS: &[&str] = &["propext", "Classical.choice", "Quot.sound"];

/// One planned `lean` compiler invocation for a module in the target's local DAG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LeanInvocation {
  pub(crate) module:       String,
  pub(crate) file:         PathBuf,
  pub(crate) is_axioms:    bool,
  pub(crate) program:      PathBuf,
  pub(crate) args:         Vec<OsString>,
  pub(crate) lean_path:    OsString,
  pub(crate) lib_path_var: &'static str,
  pub(crate) lib_path:     Option<OsString>,
  pub(crate) olean_out:    Option<PathBuf>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RunOptions {
  pub(crate) warnings_as_errors: bool,
  pub(crate) threads:            usize,
}

fn lib_path_env_name() -> &'static str {
  if cfg!(target_os = "macos") {
    "DYLD_LIBRARY_PATH"
  } else if cfg!(windows) {
    "PATH"
  } else {
    "LD_LIBRARY_PATH"
  }
}

fn join_env_paths(paths: &[PathBuf], existing: Option<&OsString>) -> OsString {
  let mut all: Vec<PathBuf> = paths.to_vec();
  if let Some(raw) = existing {
    all.extend(env::split_paths(raw));
  }
  env::join_paths(all).unwrap_or_default()
}

pub(crate) fn build_invocations(
  dag: &[LocalModule],
  store_dir: &Path,
  scratch_out: &Path,
  opts: RunOptions,
) -> Res<Vec<LeanInvocation>> {
  let layer1: Layer1Paths = collect_lean_paths(store_dir);
  let program = layer1.lean_bin.unwrap_or_else(|| PathBuf::from("lean"));

  let mut olean_search = Vec::with_capacity(layer1.olean_dirs.len() + 1);
  olean_search.push(scratch_out.to_path_buf());
  olean_search.extend(layer1.olean_dirs);
  let lean_path = join_env_paths(&olean_search, None);

  let lib_path_var = lib_path_env_name();
  let lib_path = if layer1.lib_dirs.is_empty() {
    None
  } else {
    Some(join_env_paths(&layer1.lib_dirs, env::var_os(lib_path_var).as_ref()))
  };

  let mut invocations = Vec::with_capacity(dag.len());
  for item in dag {
    let mut args = vec![
      OsString::from("-R"),
      item.src_root.as_os_str().to_os_string(),
      OsString::from("-j"),
      OsString::from(opts.threads.max(1).to_string()),
    ];
    if opts.warnings_as_errors && !item.generated {
      args.push(OsString::from("-DwarningAsError=true"));
    }
    let olean_out = if item.is_axioms {
      None
    } else {
      let mut rel_olean = PathBuf::new();
      for part in item.module.split('.') {
        rel_olean.push(part);
      }
      rel_olean.set_extension("olean");
      let full = scratch_out.join(rel_olean);
      args.push(OsString::from("-o"));
      args.push(full.as_os_str().to_os_string());
      Some(full)
    };
    args.push(item.abs_path.as_os_str().to_os_string());
    invocations.push(LeanInvocation {
      module: item.module.clone(),
      file: item.abs_path.clone(),
      is_axioms: item.is_axioms,
      program: program.clone(),
      args,
      lean_path: lean_path.clone(),
      lib_path_var,
      lib_path: lib_path.clone(),
      olean_out,
    });
  }
  Ok(invocations)
}

fn extract_quoted_theorem(before: &str) -> Option<&str> {
  let trimmed = before.trim_end();
  let without_close = trimmed.strip_suffix('\'')?;
  let line_start = without_close.rfind('\n').map_or(0, |i| i + 1);
  let line = &without_close[line_start..];
  let open = line.match_indices('\'').rfind(|&(idx, _)| idx == 0 || line.as_bytes()[idx - 1].is_ascii_whitespace())?.0;
  let theorem = &line[open + 1..];
  (!theorem.is_empty()).then_some(theorem)
}

/// Validates `#print axioms` output against Lean's three standard axioms (mirrors
/// `scripts/lean_verify_ci.py::check_axioms_output`, including multiline Lean format wrapping).
pub(crate) fn check_axioms_output(text: &str) -> Vec<String> {
  let mut errors = Vec::new();
  if text.contains("sorryAx") {
    errors.push("proof depends on sorryAx".to_string());
  }

  let mut found_any = false;
  let mut cursor = 0usize;
  while let Some(rel) = text[cursor..].find("depends on axioms:") {
    let label_start = cursor + rel;
    let after_label_idx = label_start + "depends on axioms:".len();
    let after_label = &text[after_label_idx..];
    let ws_len = after_label.len() - after_label.trim_start().len();
    let after_ws = &after_label[ws_len..];
    if let (Some(theorem), Some(after_bracket)) =
      (extract_quoted_theorem(&text[..label_start]), after_ws.strip_prefix('['))
    {
      found_any = true;
      let bracket_content_start = after_label_idx + ws_len + 1;
      let (raw_list, next_cursor) = match after_bracket.find(']') {
        | Some(end) => (&after_bracket[..end], bracket_content_start + end + 1),
        | None => {
          errors.push(format!("{theorem}: unterminated axiom list"));
          (after_bracket, text.len())
        },
      };
      for axiom in raw_list.split(',') {
        let cleaned = axiom.trim();
        if !cleaned.is_empty() && !ALLOWED_AXIOMS.contains(&cleaned) {
          errors.push(format!("{theorem}: non-standard axiom {cleaned}"));
        }
      }
      cursor = next_cursor;
    } else {
      cursor = after_label_idx;
    }
  }

  let mut no_ax_cursor = 0usize;
  while let Some(rel) = text[no_ax_cursor..].find("does not depend on any axioms") {
    let label_start = no_ax_cursor + rel;
    if extract_quoted_theorem(&text[..label_start]).is_some() {
      found_any = true;
      break;
    }
    no_ax_cursor = label_start + "does not depend on any axioms".len();
  }

  if !found_any {
    errors.push("no theorem axiom declarations found".to_string());
  }
  errors
}

fn contains_sorry_warning(text: &str) -> bool {
  text.contains("declaration uses 'sorry'") || text.contains("declaration uses `sorry`")
}

/// Prints planned `lean` invocations for `--dry-run`.
pub(crate) fn print_dry_run(invocations: &[LeanInvocation], store_dir: &Path) {
  println!("lean-check (dry-run): store={} (read-only)", store_dir.display());
  for inv in invocations {
    let rendered_args: Vec<String> = inv.args.iter().map(|a| a.to_string_lossy().into_owned()).collect();
    println!(
      "  [{}] LEAN_PATH={} {} {}",
      inv.module,
      inv.lean_path.to_string_lossy(),
      inv.program.display(),
      rendered_args.join(" ")
    );
  }
}

/// Compiles ONLY the planned module DAG into `scratch_out` using the read-only Layer 1 store.
pub(crate) fn execute_invocations(invocations: &[LeanInvocation]) -> Res<bool> {
  let mut ok = true;
  for inv in invocations {
    if let Some(olean) = &inv.olean_out {
      if let Some(parent) = olean.parent() {
        fs::create_dir_all(parent)?;
      }
    }
    let mut cmd = Command::new(&inv.program);
    cmd.args(&inv.args).env("LEAN_PATH", &inv.lean_path);
    if let Some(lib_path) = &inv.lib_path {
      cmd.env(inv.lib_path_var, lib_path);
    }
    let output = cmd.output().map_err(|e| format!("failed to run {}: {e}", inv.program.display()))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stdout.is_empty() {
      print!("{stdout}");
    }
    if !stderr.is_empty() {
      eprint!("{stderr}");
    }
    let combined = format!("{stdout}\n{stderr}");
    if !output.status.success() {
      eprintln!("lean-check: module `{}` failed (exit {:?})", inv.module, output.status.code());
      ok = false;
      break;
    }
    if contains_sorry_warning(&combined) {
      eprintln!("lean-check: module `{}` uses `sorry`", inv.module);
      ok = false;
      break;
    }
    if inv.is_axioms {
      let axiom_errors = check_axioms_output(&combined);
      if !axiom_errors.is_empty() {
        eprintln!("lean-check: `{}` axioms audit failed: {}", inv.module, axiom_errors.join("; "));
        ok = false;
        break;
      }
    }
  }
  Ok(ok)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn check_axioms_output_accepts_standard_and_rejects_sorry_or_custom() {
    let clean = "\
'foo.bar' depends on axioms: [propext, Classical.choice, Quot.sound]
'foo.baz' does not depend on any axioms
";
    assert_eq!(check_axioms_output(clean), Vec::<String>::new());

    let sorry = "'foo.bar' depends on axioms: [propext, sorryAx]\n";
    let errs = check_axioms_output(sorry);
    assert!(errs.iter().any(|e| e.contains("sorryAx")));

    let custom = "'foo.bar' depends on axioms: [propext, MyCustomAxiom]\n";
    let errs = check_axioms_output(custom);
    assert!(errs.iter().any(|e| e.contains("MyCustomAxiom")));

    assert!(!check_axioms_output("no lines here\n").is_empty());
  }

  #[test]
  fn check_axioms_output_parses_multiline_lists_and_newline_before_bracket() {
    let multiline_clean = "\
'foo.bar' depends on axioms: [propext,
  Classical.choice,
  Quot.sound]
'foo.baz' depends on axioms:
  [propext,
   Quot.sound]
";
    assert_eq!(check_axioms_output(multiline_clean), Vec::<String>::new());

    let multiline_custom = "'foo.bar' depends on axioms: [propext,\n MyCustomAxiom]\n";
    let errs = check_axioms_output(multiline_custom);
    assert_eq!(errs, vec!["foo.bar: non-standard axiom MyCustomAxiom"]);

    let newline_before_bracket_custom = "'foo.bar' depends on axioms:\n  [propext,\n   SecretAxiom]\n";
    let errs = check_axioms_output(newline_before_bracket_custom);
    assert_eq!(errs, vec!["foo.bar: non-standard axiom SecretAxiom"]);

    let unterminated = "'foo.bar' depends on axioms: [propext,\n  BadAxiom";
    let errs = check_axioms_output(unterminated);
    assert!(errs.iter().any(|e| e.contains("unterminated")));
    assert!(errs.iter().any(|e| e.contains("BadAxiom")));
  }

  #[test]
  fn build_invocations_sets_lean_path_and_warning_flags_per_module() {
    let dir = tempfile::TempDir::new().unwrap();
    let store = dir.path().join("store/v1-key");
    fs::create_dir_all(store.join("aeneas/backends/lean/.lake/build/lib/lean")).unwrap();
    fs::create_dir_all(store.join("packages/mathlib/.lake/build/lib/lean")).unwrap();
    fs::create_dir_all(store.join("toolchain/bin")).unwrap();
    fs::write(store.join("toolchain/bin/lean"), "#!/bin/sh\n").unwrap();
    let scratch = dir.path().join("scratch");
    let src_root = dir.path().join("tools/lean");

    let dag = vec![
      LocalModule {
        module:    "Demo.Types".into(),
        rel_path:  "tools/lean/Demo/Types.lean".into(),
        abs_path:  src_root.join("Demo/Types.lean"),
        src_root:  src_root.clone(),
        generated: true,
        is_axioms: false,
      },
      LocalModule {
        module:    "Demo.Proofs".into(),
        rel_path:  "tools/lean/Demo/Proofs.lean".into(),
        abs_path:  src_root.join("Demo/Proofs.lean"),
        src_root:  src_root.clone(),
        generated: false,
        is_axioms: false,
      },
      LocalModule {
        module:    "Demo.Axioms".into(),
        rel_path:  "tools/lean/Demo/Axioms.lean".into(),
        abs_path:  src_root.join("Demo/Axioms.lean"),
        src_root:  src_root.clone(),
        generated: false,
        is_axioms: true,
      },
    ];

    let invs =
      build_invocations(&dag, &store, &scratch, RunOptions { warnings_as_errors: true, threads: 4 }).unwrap();
    assert_eq!(invs.len(), 3);
    assert_eq!(invs[0].program, store.join("toolchain/bin/lean"));
    assert!(!invs[0].args.iter().any(|a| a == "-DwarningAsError=true"));
    assert!(invs[1].args.iter().any(|a| a == "-DwarningAsError=true"));
    assert!(invs[2].args.iter().any(|a| a == "-DwarningAsError=true"));
    assert_eq!(invs[0].olean_out, Some(scratch.join("Demo/Types.olean")));
    assert_eq!(invs[1].olean_out, Some(scratch.join("Demo/Proofs.olean")));
    assert_eq!(invs[2].olean_out, None);

    let search: Vec<PathBuf> = env::split_paths(&invs[0].lean_path).collect();
    assert_eq!(search[0], scratch);
    assert!(search.contains(&store.join("aeneas/backends/lean/.lake/build/lib/lean")));
    assert!(search.contains(&store.join("packages/mathlib/.lake/build/lib/lean")));
  }
}
