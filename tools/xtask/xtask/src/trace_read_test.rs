// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
};

use super::{
  crate_tree::Crates,
  decide, execute,
  manifest::{dependencies, Dependency},
  TraceRead,
};

/// A repository root under the system temp directory, removed when the test ends, even on panic.
struct Root(PathBuf);

impl Root {
  fn new(test: &str) -> Self {
    let root = std::env::temp_dir().join(format!("xtask-trace-read-{test}-{}", std::process::id()));
    if root.exists() {
      fs::remove_dir_all(&root).unwrap();
    }
    fs::create_dir_all(root.join("tools")).unwrap();
    fs::write(root.join("tools/trace.qnt"), "module trace {}\n").unwrap();
    fs::write(root.join("tools/trace.json"), "{}\n").unwrap();
    fs::write(root.join("tools/replay.rs"), r#"#[test] fn replay() { check(include_str!("trace.json")); }"#).unwrap();
    let registration = |test: &str| {
      format!(
        r#"{{"source": "tools/replay.rs", "spec": "tools/trace.qnt", "test": "{test}", "mode": "fixture", "fixture": "tools/trace.json"}}"#
      )
    };
    fs::write(root.join("reads.json"), registration("replay")).unwrap();
    fs::write(root.join("missing.json"), registration("absent")).unwrap();
    Self(root)
  }
}

impl Drop for Root {
  fn drop(&mut self) {
    let _removed = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn decide_keeps_the_order_of_mixed_registrations() {
  let root = Root::new("mixed");
  let registrations = ["missing.json", "reads.json", "missing.json"].map(str::to_owned);
  let not_found = || TraceRead::NotRead("Rust test `absent` not found".to_owned());
  assert_eq!(decide(&root.0, &registrations).unwrap(), vec![
    (registrations[0].clone(), not_found()),
    (registrations[1].clone(), TraceRead::Reads),
    (registrations[2].clone(), not_found()),
  ]);
}

#[test]
fn decide_returns_the_reason_the_cli_prints() {
  let root = Root::new("reason");
  let cli = |registrations: &[&str]| {
    let mut args = vec![root.0.to_str().unwrap().to_owned()];
    args.extend(registrations.iter().map(|r| (*r).to_owned()));
    execute(&args)
  };
  assert_eq!(cli(&["reads.json"]), Ok(()));
  assert_eq!(cli(&["missing.json", "reads.json"]), Err("missing.json: Rust test `absent` not found".to_owned()));
  let Some((_, TraceRead::NotRead(reason))) = decide(&root.0, &["missing.json".to_owned()]).unwrap().pop() else {
    panic!("missing.json must not read its trace");
  };
  assert_eq!(cli(&["missing.json"]), Err(format!("missing.json: {reason}")));
}

#[test]
fn decide_credits_a_registered_replay() {
  let root = Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../.."));
  let registrations = ["mbt-replays/trace-read.json".to_owned()];
  assert_eq!(decide(root, &registrations).unwrap(), vec![(registrations[0].clone(), TraceRead::Reads)]);
}

#[test]
fn decide_rejects_an_empty_registration_list() {
  let root = Root::new("empty");
  assert_eq!(decide(&root.0, &[]), Err("no registration to check".to_owned()));
  assert_eq!(
    execute(&[root.0.to_str().unwrap().to_owned()]),
    Err("usage: xtask trace-read ROOT REGISTRATION".to_owned())
  );
}

#[test]
fn decide_fails_on_an_unresolved_root() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-absent-{}", std::process::id()));
  let registrations = ["reads.json".to_owned()];
  assert_eq!(decide(&root, &registrations).unwrap_err(), root.canonicalize().unwrap_err().to_string());
}

#[test]
fn manifest_dependencies_classify_external_local_workspace_target_and_conflicts() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-manifest-{}", std::process::id()));
  if root.exists() {
    fs::remove_dir_all(&root).unwrap();
  }
  let guard = Root(root);
  fs::create_dir_all(guard.0.join("app/src")).unwrap();
  fs::create_dir_all(guard.0.join("helper/src")).unwrap();
  fs::create_dir_all(guard.0.join("shared/src")).unwrap();
  fs::write(
    guard.0.join("Cargo.toml"),
    "[workspace]\nmembers = [\"app\", \"helper\", \"shared\"]\n[workspace.dependencies]\nshared-lib = { path = \"shared\" }\n",
  )
  .unwrap();
  fs::write(guard.0.join("helper/Cargo.toml"), "[package]\nname = \"helper\"\nversion = \"0.1.0\"\n").unwrap();
  fs::write(guard.0.join("helper/src/lib.rs"), "").unwrap();
  fs::write(guard.0.join("shared/Cargo.toml"), "[package]\nname = \"shared-lib\"\nversion = \"0.1.0\"\n").unwrap();
  fs::write(guard.0.join("shared/src/lib.rs"), "").unwrap();
  fs::write(
    guard.0.join("app/Cargo.toml"),
    "[package]\nname = \"app-crate\"\nversion = \"0.1.0\"\n[dependencies]\nquint-connect = \"0.1\"\nhelper = { path = \"../helper\" }\nshared-lib = { workspace = true }\nconflict = \"0.1\"\n[dev-dependencies]\nconflict = { path = \"../helper\" }\n[target.'cfg(unix)'.dependencies]\nunix-only = \"1\"\n",
  )
  .unwrap();
  fs::write(guard.0.join("app/src/lib.rs"), "").unwrap();

  let deps = dependencies(&guard.0.join("app/Cargo.toml"));
  assert_eq!(deps.get("quint_connect"), Some(&Dependency::External));
  assert_eq!(deps.get("unix_only"), Some(&Dependency::External));
  assert_eq!(deps.get("conflict"), Some(&Dependency::Unknown));
  assert_eq!(
    deps.get("helper"),
    Some(&Dependency::Local {
      root:     guard.0.join("helper/src/lib.rs").canonicalize().unwrap(),
      manifest: guard.0.join("helper/Cargo.toml").canonicalize().unwrap(),
    })
  );
  assert_eq!(
    deps.get("shared_lib"),
    Some(&Dependency::Local {
      root:     guard.0.join("shared/src/lib.rs").canonicalize().unwrap(),
      manifest: guard.0.join("shared/Cargo.toml").canonicalize().unwrap(),
    })
  );
  assert_eq!(
    deps.get("app_crate"),
    Some(&Dependency::Local {
      root:     guard.0.join("app/src/lib.rs").canonicalize().unwrap(),
      manifest: guard.0.join("app/Cargo.toml").canonicalize().unwrap(),
    })
  );
}

#[test]
fn crate_tree_discovers_flat_nested_path_and_incomplete_modules() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-tree-{}", std::process::id()));
  if root.exists() {
    fs::remove_dir_all(&root).unwrap();
  }
  let guard = Root(root);
  fs::create_dir_all(guard.0.join("pkg/src/nested")).unwrap();
  fs::write(guard.0.join("pkg/Cargo.toml"), "[package]\nname = \"pkg\"\nversion = \"0.1.0\"\n").unwrap();
  fs::write(
    guard.0.join("pkg/src/lib.rs"),
    "mod flat;\nmod nested;\n#[path = \"custom.rs\"]\nmod aliased;\n#[cfg_attr(all(), path = \"hidden.rs\")]\nmod hidden;\n",
  )
  .unwrap();
  fs::write(guard.0.join("pkg/src/flat.rs"), "").unwrap();
  fs::write(guard.0.join("pkg/src/nested/mod.rs"), "").unwrap();
  fs::write(guard.0.join("pkg/src/custom.rs"), "").unwrap();

  let crates = Crates::default();
  let lib_rs = guard.0.join("pkg/src/lib.rs").canonicalize().unwrap();
  let manifest = guard.0.join("pkg/Cargo.toml").canonicalize().unwrap();
  for rel in ["pkg/src/flat.rs", "pkg/src/nested/mod.rs", "pkg/src/custom.rs"] {
    let file = guard.0.join(rel).canonicalize().unwrap();
    let module = crates.discover(&file, None);
    assert_eq!(module.root(), Some(lib_rs.as_path()), "{rel}");
    assert_eq!(module.manifest(), Some(manifest.as_path()), "{rel}");
  }
  let tree = crates.tree(&lib_rs, Some(&manifest));
  assert!(tree.incomplete, "cfg_attr path module must mark tree incomplete");
  assert_eq!(tree.files.len(), 3);
}

#[test]
fn crate_tree_resolves_inline_path_modules() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-inline-path-{}", std::process::id()));
  if root.exists() {
    fs::remove_dir_all(&root).unwrap();
  }
  let guard = Root(root);
  fs::create_dir_all(guard.0.join("pkg/src/kernel_src/kernel")).unwrap();
  fs::create_dir_all(guard.0.join("pkg/src/kernel_crate")).unwrap();
  fs::write(guard.0.join("pkg/Cargo.toml"), "[package]\nname = \"pkg\"\nversion = \"0.1.0\"\n").unwrap();
  fs::write(
    guard.0.join("pkg/src/lib.rs"),
    "#[path = \"kernel_src\"]\nmod kernel_crate {\n  pub mod kernel;\n  #[path = \"extra.rs\"]\n  pub mod extra;\n}\n",
  )
  .unwrap();
  fs::write(guard.0.join("pkg/src/kernel_src/kernel.rs"), "pub mod leaf;\n").unwrap();
  fs::write(guard.0.join("pkg/src/kernel_src/kernel/leaf.rs"), "").unwrap();
  fs::write(guard.0.join("pkg/src/kernel_src/extra.rs"), "").unwrap();
  fs::write(guard.0.join("pkg/src/kernel_crate/kernel.rs"), "").unwrap();

  let crates = Crates::default();
  let lib_rs = guard.0.join("pkg/src/lib.rs").canonicalize().unwrap();
  for rel in ["pkg/src/kernel_src/kernel.rs", "pkg/src/kernel_src/kernel/leaf.rs", "pkg/src/kernel_src/extra.rs"] {
    let file = guard.0.join(rel).canonicalize().unwrap();
    let module = crates.discover(&file, None);
    assert_eq!(module.root(), Some(lib_rs.as_path()), "{rel}");
  }
  let decoy = guard.0.join("pkg/src/kernel_crate/kernel.rs").canonicalize().unwrap();
  assert_eq!(crates.discover(&decoy, None).root(), None);
}

#[test]
fn crate_tree_keeps_ownership_unknown_when_competing_tree_is_incomplete() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-competing-{}", std::process::id()));
  if root.exists() {
    fs::remove_dir_all(&root).unwrap();
  }
  let guard = Root(root);
  fs::create_dir_all(guard.0.join("pkg/src")).unwrap();
  fs::write(guard.0.join("pkg/Cargo.toml"), "[package]\nname = \"pkg\"\nversion = \"0.1.0\"\n").unwrap();
  fs::write(guard.0.join("pkg/src/lib.rs"), "#[path = \"shared.rs\"]\nmod shared;\n").unwrap();
  fs::write(guard.0.join("pkg/src/main.rs"), "#[cfg_attr(all(), path = \"shared.rs\")]\nmod other;\n").unwrap();
  fs::write(guard.0.join("pkg/src/shared.rs"), "").unwrap();

  let crates = Crates::default();
  let shared = guard.0.join("pkg/src/shared.rs").canonicalize().unwrap();
  assert_eq!(crates.discover(&shared, None).root(), None);
}

#[test]
fn crate_tree_uses_declared_manifest_targets_over_defaults() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-targets-{}", std::process::id()));
  if root.exists() {
    fs::remove_dir_all(&root).unwrap();
  }
  let guard = Root(root);
  fs::create_dir_all(guard.0.join("lib_override/src")).unwrap();
  fs::write(
    guard.0.join("lib_override/Cargo.toml"),
    "[package]\nname = \"lib-override\"\nversion = \"0.1.0\"\n[lib]\npath = \"src/actual.rs\"\n",
  )
  .unwrap();
  fs::write(guard.0.join("lib_override/src/lib.rs"), "mod helper;\n").unwrap();
  fs::write(guard.0.join("lib_override/src/actual.rs"), "mod helper;\n").unwrap();
  fs::write(guard.0.join("lib_override/src/helper.rs"), "").unwrap();

  fs::create_dir_all(guard.0.join("auto_disabled/src")).unwrap();
  fs::write(
    guard.0.join("auto_disabled/Cargo.toml"),
    "[package]\nname = \"auto-disabled\"\nversion = \"0.1.0\"\nautolib = false\nautobins = false\n[[bin]]\nname = \"cli\"\npath = \"src/cli.rs\"\n",
  )
  .unwrap();
  fs::write(guard.0.join("auto_disabled/src/lib.rs"), "mod helper;\n").unwrap();
  fs::write(guard.0.join("auto_disabled/src/main.rs"), "mod helper;\n").unwrap();
  fs::write(guard.0.join("auto_disabled/src/cli.rs"), "mod helper;\n").unwrap();
  fs::write(guard.0.join("auto_disabled/src/helper.rs"), "").unwrap();

  let crates = Crates::default();
  let actual = guard.0.join("lib_override/src/actual.rs").canonicalize().unwrap();
  let lib_helper = guard.0.join("lib_override/src/helper.rs").canonicalize().unwrap();
  assert_eq!(crates.discover(&lib_helper, None).root(), Some(actual.as_path()));

  let cli = guard.0.join("auto_disabled/src/cli.rs").canonicalize().unwrap();
  let bin_helper = guard.0.join("auto_disabled/src/helper.rs").canonicalize().unwrap();
  assert_eq!(crates.discover(&bin_helper, None).root(), Some(cli.as_path()));
}

#[test]
fn manifest_dependencies_use_lib_name_for_unrenamed_local_deps_and_preserve_renames() {
  let root = std::env::temp_dir().join(format!("xtask-trace-read-libname-{}", std::process::id()));
  if root.exists() {
    fs::remove_dir_all(&root).unwrap();
  }
  let guard = Root(root);
  fs::create_dir_all(guard.0.join("app/src")).unwrap();
  fs::create_dir_all(guard.0.join("helper/src")).unwrap();
  fs::create_dir_all(guard.0.join("ws-helper/src")).unwrap();
  fs::write(
    guard.0.join("Cargo.toml"),
    "[workspace]\nmembers = [\"app\", \"helper\", \"ws-helper\"]\n[workspace.dependencies]\nws-helper = { path = \"ws-helper\" }\nws-alias = { package = \"ws-helper\", path = \"ws-helper\" }\n",
  )
  .unwrap();
  fs::write(
    guard.0.join("helper/Cargo.toml"),
    "[package]\nname = \"helper\"\nversion = \"0.1.0\"\n[lib]\nname = \"custom_helper\"\n",
  )
  .unwrap();
  fs::write(guard.0.join("helper/src/lib.rs"), "").unwrap();
  fs::write(
    guard.0.join("ws-helper/Cargo.toml"),
    "[package]\nname = \"ws-helper\"\nversion = \"0.1.0\"\n[lib]\nname = \"custom_ws_helper\"\n",
  )
  .unwrap();
  fs::write(guard.0.join("ws-helper/src/lib.rs"), "").unwrap();
  fs::write(
    guard.0.join("app/Cargo.toml"),
    "[package]\nname = \"app\"\nversion = \"0.1.0\"\n[dependencies]\nhelper = { path = \"../helper\" }\naliased-helper = { package = \"helper\", path = \"../helper\" }\nws-helper = { workspace = true }\nws-alias = { workspace = true }\n",
  )
  .unwrap();
  fs::write(guard.0.join("app/src/lib.rs"), "").unwrap();

  let deps = dependencies(&guard.0.join("app/Cargo.toml"));
  let helper_dep = Dependency::Local {
    root:     guard.0.join("helper/src/lib.rs").canonicalize().unwrap(),
    manifest: guard.0.join("helper/Cargo.toml").canonicalize().unwrap(),
  };
  let ws_dep = Dependency::Local {
    root:     guard.0.join("ws-helper/src/lib.rs").canonicalize().unwrap(),
    manifest: guard.0.join("ws-helper/Cargo.toml").canonicalize().unwrap(),
  };
  assert_eq!(deps.get("custom_helper"), Some(&helper_dep));
  assert_eq!(deps.get("helper"), None);
  assert_eq!(deps.get("aliased_helper"), Some(&helper_dep));
  assert_eq!(deps.get("custom_ws_helper"), Some(&ws_dep));
  assert_eq!(deps.get("ws_helper"), None);
  assert_eq!(deps.get("ws_alias"), Some(&ws_dep));
}
