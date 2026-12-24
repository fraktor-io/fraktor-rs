use std::{
  env, fs,
  path::PathBuf,
  sync::atomic::{AtomicUsize, Ordering},
};

use super::ModuleGraph;
use crate::workspace::Workspace;

fn build_graph(name: &str, files: &[(&str, &str)]) -> ModuleGraph {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root = env::temp_dir().join(format!(
    "cfg-std-graph-{name}-{}-{}",
    std::process::id(),
    NEXT.fetch_add(1, Ordering::Relaxed)
  ));
  for (rel, content) in files {
    let file = root.join(rel);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, content).unwrap();
  }
  let workspace = Workspace::new();
  let src: PathBuf = root.join("crates/pkg/src");
  let graph = ModuleGraph::of_src(&src, &workspace);
  fs::remove_dir_all(&root).unwrap();
  graph
}

#[test]
fn library_extension_item_macro_keeps_module_graph_certain() {
  for (label, body) in [
    (
      "grouped-import-named",
      "use fraktor_actor_kernel::{kernel::sync::Arc, library_extension};\n\
       library_extension!(pub SYSTEM_MATERIALIZER => SystemMaterializerId);\n",
    ),
    (
      "direct-import-anonymous",
      "use fraktor_actor_kernel::library_extension;\n\
       library_extension!(SystemMaterializerId);\n",
    ),
  ] {
    let graph = build_graph(
      label,
      &[
        ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
        ("crates/pkg/src/kernel.rs", "mod a;\n"),
        ("crates/pkg/src/kernel/a.rs", body),
      ],
    );
    assert!(!graph.uncertain, "{label} should keep ModuleGraph.uncertain = false");
  }
}

#[test]
fn unknown_or_redefined_item_macro_keeps_module_graph_uncertain() {
  for (label, body) in [
    ("unknown-item-macro", "unknown_item_macro!(pub SYSTEM_MATERIALIZER => SystemMaterializerId);\n"),
    (
      "qualified-call-not-exempt",
      "fraktor_actor_kernel::library_extension!(pub SYSTEM_MATERIALIZER => SystemMaterializerId);\n",
    ),
    (
      "tokens-containing-mod",
      "use fraktor_actor_kernel::library_extension;\n\
       library_extension!(pub FOO => { mod secret; });\n",
    ),
    (
      "local-redefinition",
      "macro_rules! library_extension { () => { mod secret; }; }\n\
       library_extension!();\n",
    ),
    (
      "raw-ident-local-redefinition",
      "macro_rules! r#library_extension { () => { mod secret; }; }\n\
       library_extension!();\n",
    ),
  ] {
    let graph = build_graph(
      label,
      &[
        ("crates/pkg/src/lib.rs", "pub mod kernel;\n"),
        ("crates/pkg/src/kernel.rs", "mod a;\n"),
        ("crates/pkg/src/kernel/a.rs", body),
      ],
    );
    assert!(graph.uncertain, "{label} must keep ModuleGraph.uncertain = true");
  }
}
