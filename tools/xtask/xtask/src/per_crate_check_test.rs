// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use tempfile::TempDir;

use super::{
  extract_error_lines, git_changed_files, normalize_repo_path, parse_args, resolve_targets,
  select_changed_and_dependents, workspace_library_crates, DependencyMetadata, Metadata, Options, PackageMetadata,
  TargetMetadata,
};

fn sample_metadata() -> Metadata {
  Metadata {
    workspace_root:    PathBuf::from("/repo"),
    workspace_members: vec!["id-kernel".into(), "id-stream".into(), "id-typed".into(), "id-cli".into()],
    packages:          vec![
      PackageMetadata {
        id:            "id-kernel".into(),
        name:          "fraktor-actor-kernel".into(),
        manifest_path: PathBuf::from("/repo/crates/actor/kernel/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![],
      },
      PackageMetadata {
        id:            "id-stream".into(),
        name:          "fraktor-stream-kernel".into(),
        manifest_path: PathBuf::from("/repo/crates/stream/kernel/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![DependencyMetadata { name: "fraktor-actor-kernel".into(), kind: None }],
      },
      PackageMetadata {
        id:            "id-typed".into(),
        name:          "fraktor-stream-typed-kernel".into(),
        manifest_path: PathBuf::from("/repo/crates/stream-typed/kernel/Cargo.toml"),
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
        dependencies:  vec![DependencyMetadata { name: "fraktor-stream-typed-kernel".into(), kind: None }],
      },
    ],
  }
}

#[test]
fn workspace_library_crates_skips_binary_only_members() {
  let metadata = sample_metadata();
  let names: Vec<&str> = workspace_library_crates(&metadata).unwrap().into_iter().map(|p| p.name.as_str()).collect();
  assert_eq!(names, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed-kernel"]);
}

#[test]
fn changed_selection_propagates_to_transitive_library_dependents() {
  let metadata = sample_metadata();
  let changed = vec!["crates/actor/kernel/src/lib.rs".into()];
  let selected = select_changed_and_dependents(&metadata, &changed).unwrap();
  assert_eq!(selected, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed-kernel"]);

  let leaf_changed = vec!["crates/stream-typed/kernel/src/lib.rs".into()];
  assert_eq!(select_changed_and_dependents(&metadata, &leaf_changed).unwrap(), vec!["fraktor-stream-typed-kernel"]);

  let docs_only = vec!["README.md".into()];
  assert!(select_changed_and_dependents(&metadata, &docs_only).unwrap().is_empty());

  let lockfile = vec!["Cargo.lock".into()];
  assert_eq!(select_changed_and_dependents(&metadata, &lockfile).unwrap(), vec![
    "fraktor-actor-kernel",
    "fraktor-stream-kernel",
    "fraktor-stream-typed-kernel"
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
    ["-p", "fraktor-stream-typed-kernel", "--changed-from", "origin/main", "--list"].into_iter().map(str::to_string).collect();
  let opts = parse_args(&args).unwrap();
  assert_eq!(opts.packages, vec!["fraktor-stream-typed-kernel"]);
  assert_eq!(opts.changed_from.as_deref(), Some("origin/main"));
  assert!(opts.list_only);

  let bad: Vec<String> = vec!["--bogus".into()];
  assert!(parse_args(&bad).is_err());
}

#[test]
fn changed_selection_treats_global_build_inputs_as_workspace_wide() {
  let metadata = sample_metadata();
  let all_libs = vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed-kernel"];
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
  let src_file = dir.path().join("crates/actor/kernel/src/moved.rs");
  fs::create_dir_all(src_file.parent().unwrap()).unwrap();
  fs::write(&src_file, "pub fn answer() -> u32 { 42 }\n").unwrap();
  run_git(dir.path(), &["add", "."]);
  run_git(dir.path(), &["commit", "-m", "initial"]);

  let dst_file = dir.path().join("crates/stream-typed/kernel/src/moved.rs");
  fs::create_dir_all(dst_file.parent().unwrap()).unwrap();
  run_git(dir.path(), &["mv", "crates/actor/kernel/src/moved.rs", "crates/stream-typed/kernel/src/moved.rs"]);
  run_git(dir.path(), &["commit", "-m", "move file across crates"]);

  let changed = git_changed_files(dir.path(), "HEAD~1").unwrap();
  assert!(changed.contains(&"crates/actor/kernel/src/moved.rs".to_string()), "got: {changed:?}");
  assert!(changed.contains(&"crates/stream-typed/kernel/src/moved.rs".to_string()), "got: {changed:?}");

  let metadata = sample_metadata();
  let selected = select_changed_and_dependents(&metadata, &changed).unwrap();
  assert_eq!(selected, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed-kernel"]);
}

#[test]
fn git_changed_files_includes_untracked_files_and_skips_ignored() {
  let dir = TempDir::new().unwrap();
  run_git(dir.path(), &["init"]);
  fs::write(dir.path().join(".gitignore"), "target/\n").unwrap();
  let base_file = dir.path().join("crates/actor/kernel/src/lib.rs");
  fs::create_dir_all(base_file.parent().unwrap()).unwrap();
  fs::write(&base_file, "pub fn base() {}\n").unwrap();
  run_git(dir.path(), &["add", "."]);
  run_git(dir.path(), &["commit", "-m", "initial"]);

  let build_rs = dir.path().join("crates/actor/kernel/build.rs");
  fs::write(&build_rs, "fn main() {}\n").unwrap();
  let ignored = dir.path().join("target/generated.rs");
  fs::create_dir_all(ignored.parent().unwrap()).unwrap();
  fs::write(&ignored, "// ignored\n").unwrap();

  let changed = git_changed_files(dir.path(), "HEAD").unwrap();
  assert_eq!(changed, vec!["crates/actor/kernel/build.rs"]);

  let metadata = sample_metadata();
  let selected = select_changed_and_dependents(&metadata, &changed).unwrap();
  assert_eq!(selected, vec!["fraktor-actor-kernel", "fraktor-stream-kernel", "fraktor-stream-typed-kernel"]);
}

fn nested_metadata(workspace_root: PathBuf) -> Metadata {
  Metadata {
    workspace_root:    workspace_root.clone(),
    workspace_members: vec!["id-domain".into(), "id-app".into()],
    packages:          vec![
      PackageMetadata {
        id:            "id-domain".into(),
        name:          "xtask-domain".into(),
        manifest_path: workspace_root.join("xtask-domain/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![],
      },
      PackageMetadata {
        id:            "id-app".into(),
        name:          "xtask-app".into(),
        manifest_path: workspace_root.join("xtask-app/Cargo.toml"),
        targets:       vec![TargetMetadata { kind: vec!["lib".into()] }],
        dependencies:  vec![DependencyMetadata { name: "xtask-domain".into(), kind: None }],
      },
    ],
  }
}

#[test]
fn git_changed_files_normalizes_paths_for_nested_workspace() {
  let dir = TempDir::new().unwrap();
  run_git(dir.path(), &["init"]);
  let nested = dir.path().join("tools/xtask");
  let domain_lib = nested.join("xtask-domain/src/lib.rs");
  fs::create_dir_all(domain_lib.parent().unwrap()).unwrap();
  fs::write(&domain_lib, "pub fn v1() {}\n").unwrap();
  fs::write(nested.join("Cargo.toml"), "[workspace]\n").unwrap();
  fs::write(dir.path().join("Cargo.lock"), "# root lock\n").unwrap();
  run_git(dir.path(), &["add", "."]);
  run_git(dir.path(), &["commit", "-m", "initial"]);

  let metadata = nested_metadata(nested.clone());

  // Changes outside the nested workspace (including root Cargo.lock) select nothing.
  fs::write(dir.path().join("Cargo.lock"), "# updated root lock\n").unwrap();
  let outside = git_changed_files(&nested, "HEAD").unwrap();
  assert!(outside.is_empty(), "expected no nested changes, got: {outside:?}");
  assert!(select_changed_and_dependents(&metadata, &outside).unwrap().is_empty());

  // Tracked and untracked changes inside the nested workspace are workspace-relative.
  fs::write(&domain_lib, "pub fn v2() {}\n").unwrap();
  let untracked = nested.join("xtask-domain/src/added.rs");
  fs::write(&untracked, "pub fn added() {}\n").unwrap();
  let changed = git_changed_files(&nested, "HEAD").unwrap();
  assert_eq!(changed, vec!["xtask-domain/src/added.rs", "xtask-domain/src/lib.rs"]);
  assert_eq!(select_changed_and_dependents(&metadata, &changed).unwrap(), vec!["xtask-app", "xtask-domain"]);

  // Nested Cargo.toml triggers workspace-wide selection for the nested workspace.
  fs::remove_file(&untracked).unwrap();
  run_git(dir.path(), &["checkout", "--", "tools/xtask/xtask-domain/src/lib.rs"]);
  fs::write(nested.join("Cargo.toml"), "[workspace]\n# updated\n").unwrap();
  let manifest_changed = git_changed_files(&nested, "HEAD").unwrap();
  assert_eq!(manifest_changed, vec!["Cargo.toml"]);
  assert_eq!(select_changed_and_dependents(&metadata, &manifest_changed).unwrap(), vec!["xtask-app", "xtask-domain"]);

  // Ancestor rust-toolchain.toml still triggers workspace-wide selection.
  run_git(dir.path(), &["checkout", "--", "tools/xtask/Cargo.toml"]);
  fs::write(dir.path().join("rust-toolchain.toml"), "[toolchain]\n").unwrap();
  let toolchain_changed = git_changed_files(&nested, "HEAD").unwrap();
  assert_eq!(toolchain_changed, vec!["rust-toolchain.toml"]);
  assert_eq!(select_changed_and_dependents(&metadata, &toolchain_changed).unwrap(), vec!["xtask-app", "xtask-domain"]);
}

#[test]
fn normalize_repo_path_handles_nested_and_ancestor_rules() {
  assert_eq!(normalize_repo_path("crates/a/src/lib.rs", ""), Some("crates/a/src/lib.rs".into()));
  assert_eq!(
    normalize_repo_path("tools/xtask/xtask-domain/src/lib.rs", "tools/xtask/"),
    Some("xtask-domain/src/lib.rs".into())
  );
  assert_eq!(normalize_repo_path("tools/xtask/Cargo.lock", "tools/xtask/"), Some("Cargo.lock".into()));
  assert_eq!(normalize_repo_path("tools/xtask-other/src/lib.rs", "tools/xtask/"), None);
  assert_eq!(normalize_repo_path("Cargo.lock", "tools/xtask/"), None);
  assert_eq!(normalize_repo_path("rust-toolchain.toml", "tools/xtask/"), Some("rust-toolchain.toml".into()));
  assert_eq!(normalize_repo_path(".cargo/config.toml", "tools/xtask/"), Some(".cargo/config.toml".into()));
  assert_eq!(normalize_repo_path("tools/.cargo/config.toml", "tools/xtask/"), Some(".cargo/config.toml".into()));
  assert_eq!(normalize_repo_path("tools/other/.cargo/config.toml", "tools/xtask/"), None);
}

#[test]
fn extract_error_lines_prefers_specific_compiler_errors() {
  let stderr = "\
   Compiling fraktor-stream-typed-kernel v0.0.0 (/repo/crates/stream-typed/kernel)
error[E0432]: unresolved import `fraktor_actor_kernel::AskError`
 --> crates/stream-typed/kernel/src/actor_flow.rs:5:5
error: could not compile `fraktor-stream-typed-kernel` (lib) due to 1 previous error
";
  assert_eq!(extract_error_lines(stderr), vec!["error[E0432]: unresolved import `fraktor_actor_kernel::AskError`"]);
}
