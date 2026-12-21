// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use tempfile::TempDir;

use super::{
  extract_error_lines, git_changed_files, parse_args, resolve_targets, select_changed_and_dependents,
  workspace_library_crates, DependencyMetadata, Metadata, Options, PackageMetadata, TargetMetadata,
};

fn sample_metadata() -> Metadata {
  Metadata {
    workspace_root:    PathBuf::from("/repo"),
    workspace_members: vec!["id-kernel".into(), "id-stream".into(), "id-typed".into(), "id-cli".into()],
    packages:          vec![
      PackageMetadata {
        id:            "id-kernel".into(),
        name:          "fraktor-actor-kernel".into(),
        manifest_path: PathBuf::from("/repo/crates/fraktor-actor-kernel/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![],
      },
      PackageMetadata {
        id:            "id-stream".into(),
        name:          "fraktor-stream-kernel".into(),
        manifest_path: PathBuf::from("/repo/crates/fraktor-stream-kernel/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![DependencyMetadata { name: "fraktor-actor-kernel".into(), kind: None }],
      },
      PackageMetadata {
        id:            "id-typed".into(),
        name:          "fraktor-stream-typed".into(),
        manifest_path: PathBuf::from("/repo/crates/fraktor-stream-typed/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![
          DependencyMetadata { name: "fraktor-actor-kernel".into(), kind: None },
          DependencyMetadata { name: "fraktor-stream-kernel".into(), kind: None },
        ],
      },
      PackageMetadata {
        id:            "id-cli".into(),
        name:          "fraktor-cli".into(),
        manifest_path: PathBuf::from("/repo/crates/fraktor-cli/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["bin".into()] }],
        dependencies:  vec![DependencyMetadata { name: "fraktor-stream-typed".into(), kind: None }],
      },
    ],
  }
}

#[test]
fn workspace_library_crates_skips_binary_only_members() {
  let metadata = sample_metadata();
  let names: Vec<&str> = workspace_library_crates(&metadata).unwrap().into_iter().map(|p| p.name.as_str()).collect();
  assert_eq!(names, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed"]);
}

#[test]
fn changed_selection_propagates_to_transitive_library_dependents() {
  let metadata = sample_metadata();
  let changed = vec!["crates/fraktor-actor-kernel/src/lib.rs".into()];
  let selected = select_changed_and_dependents(&metadata, &changed).unwrap();
  assert_eq!(selected, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed"]);

  let leaf_changed = vec!["crates/fraktor-stream-typed/src/lib.rs".into()];
  assert_eq!(select_changed_and_dependents(&metadata, &leaf_changed).unwrap(), vec!["fraktor-stream-typed"]);

  let docs_only = vec!["README.md".into()];
  assert!(select_changed_and_dependents(&metadata, &docs_only).unwrap().is_empty());

  let lockfile = vec!["Cargo.lock".into()];
  assert_eq!(select_changed_and_dependents(&metadata, &lockfile).unwrap(), vec![
    "fraktor-actor-kernel",
    "fraktor-stream-kernel",
    "fraktor-stream-typed"
  ]);
}

#[test]
fn resolve_targets_rejects_non_library_or_unknown_package() {
  let metadata = sample_metadata();
  let options = Options {
    manifest_path: PathBuf::from("/repo/Cargo.toml"),
    packages:      vec!["fraktor-cli".into()],
    changed_from:  None,
    list_only:     false,
  };
  let err = resolve_targets(&metadata, &options, None).unwrap_err();
  assert!(err.contains("fraktor-cli"), "unexpected error: {err}");
}

#[test]
fn parse_args_handles_flags_and_rejects_unknown() {
  let args: Vec<String> =
    ["-p", "fraktor-stream-typed", "--changed-from", "origin/main", "--list"].into_iter().map(str::to_string).collect();
  let opts = parse_args(&args).unwrap();
  assert_eq!(opts.packages, vec!["fraktor-stream-typed"]);
  assert_eq!(opts.changed_from.as_deref(), Some("origin/main"));
  assert!(opts.list_only);

  let bad: Vec<String> = vec!["--bogus".into()];
  assert!(parse_args(&bad).is_err());
}

#[test]
fn changed_selection_treats_global_build_inputs_as_workspace_wide() {
  let metadata = sample_metadata();
  let all_libs = vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed"];
  for path in
    ["Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "rust-toolchain", ".cargo/config.toml", ".cargo/config"]
  {
    let selected = select_changed_and_dependents(&metadata, &[path.into()]).unwrap();
    assert_eq!(selected, all_libs, "expected workspace-wide selection for {path}");
  }
}

fn run_git(dir: &Path, args: &[&str]) {
  let output = Command::new("git")
    .arg("-C")
    .arg(dir)
    .args(["-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"])
    .args(args)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE")
    .output()
    .expect("run git");
  assert!(output.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&output.stderr));
}

#[test]
fn git_changed_files_reports_both_source_and_destination_on_rename() {
  let dir = TempDir::new().unwrap();
  run_git(dir.path(), &["init"]);
  let src_file = dir.path().join("crates/fraktor-actor-kernel/src/moved.rs");
  fs::create_dir_all(src_file.parent().unwrap()).unwrap();
  fs::write(&src_file, "pub fn answer() -> u32 { 42 }\n").unwrap();
  run_git(dir.path(), &["add", "."]);
  run_git(dir.path(), &["commit", "-m", "initial"]);

  let dst_file = dir.path().join("crates/fraktor-stream-typed/src/moved.rs");
  fs::create_dir_all(dst_file.parent().unwrap()).unwrap();
  run_git(dir.path(), &["mv", "crates/fraktor-actor-kernel/src/moved.rs", "crates/fraktor-stream-typed/src/moved.rs"]);
  run_git(dir.path(), &["commit", "-m", "move file across crates"]);

  let changed = git_changed_files(dir.path(), "HEAD~1").unwrap();
  assert!(changed.contains(&"crates/fraktor-actor-kernel/src/moved.rs".to_string()), "got: {changed:?}");
  assert!(changed.contains(&"crates/fraktor-stream-typed/src/moved.rs".to_string()), "got: {changed:?}");

  let metadata = sample_metadata();
  let selected = select_changed_and_dependents(&metadata, &changed).unwrap();
  assert_eq!(selected, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed"]);
}

#[test]
fn extract_error_lines_prefers_specific_compiler_errors() {
  let stderr = "\
   Compiling fraktor-stream-typed v0.0.0 (/repo/crates/fraktor-stream-typed)
error[E0432]: unresolved import `fraktor_actor_kernel::AskError`
 --> crates/fraktor-stream-typed/src/actor_flow.rs:5:5
error: could not compile `fraktor-stream-typed` (lib) due to 1 previous error
";
  assert_eq!(extract_error_lines(stderr), vec!["error[E0432]: unresolved import `fraktor_actor_kernel::AskError`"]);
}
