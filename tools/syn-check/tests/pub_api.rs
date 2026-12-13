// SPDX-License-Identifier: Apache-2.0

use std::{
  env, fs,
  io::ErrorKind,
  path::{Path, PathBuf},
  process,
};

use syn_check::pub_api;

fn reserve_temp_dir_in(base: &Path, prefix: &str) -> PathBuf {
  let pid = process::id();
  let mut attempt = 0_u32;
  loop {
    let dir = base.join(format!("{prefix}-{pid}-{attempt}"));
    match fs::create_dir(&dir) {
      | Ok(()) => return dir,
      | Err(error) if error.kind() == ErrorKind::AlreadyExists => attempt += 1,
      | Err(error) => panic!("create temporary directory {}: {error}", dir.display()),
    }
  }
}

struct TempCrate {
  root: PathBuf,
}

impl TempCrate {
  fn new(label: &str) -> Self {
    Self::new_in(&env::temp_dir(), label)
  }

  fn new_in(base: &Path, label: &str) -> Self {
    let root = reserve_temp_dir_in(base, &format!("syn-check-pub-api-{label}"));
    let tmp = Self { root };
    fs::create_dir(tmp.root.join("src")).expect("create src dir");
    tmp
  }

  fn write(&self, rel: &str, content: &str) {
    let path = self.root.join(rel);
    if let Some(parent) = path.parent() {
      fs::create_dir_all(parent).expect("create parent");
    }
    fs::write(path, content).expect("write fixture");
  }

  fn path(&self) -> &Path {
    &self.root
  }
}

impl Drop for TempCrate {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.root));
  }
}

#[test]
fn extracts_reexported_leaf_types_and_methods_and_ignores_private_and_tests() {
  let tmp = TempCrate::new("wiring");
  tmp.write("Cargo.toml", "[package]\nname = \"demo-crate\"\nversion = \"0.1.0\"\n");
  tmp.write("src/lib.rs", "pub mod kernel;\n#[cfg(test)]\npub mod test_only { pub struct Ignored; }\n");
  tmp.write(
    "src/kernel.rs",
    "mod internal;\nmod widget_value;\npub use widget_value::Widget;\npub(crate) use internal::Secret;\n",
  );
  tmp.write("src/kernel/internal.rs", "pub struct Secret;\nimpl Secret { pub fn hidden(&self) {} }\n");
  tmp.write(
    "src/kernel/widget_value.rs",
    "#[cfg(test)]\n#[path = \"widget_value_test.rs\"]\nmod tests;\npub struct Widget { pub count: usize, private_field: bool }\nimpl Widget {\n  pub fn create(name: &str) -> Self { Self { count: name.len(), private_field: false } }\n  pub(crate) fn internal_only(&self) {}\n}\n",
  );
  tmp.write("src/kernel/widget_value_test.rs", "pub fn helper_in_test() {}\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(items.contains(&"pub mod demo_crate::kernel".to_string()), "{items:#?}");
  assert!(items.contains(&"pub struct demo_crate::kernel::Widget".to_string()), "{items:#?}");
  assert!(items.contains(&"pub demo_crate::kernel::Widget::count: usize".to_string()), "{items:#?}");
  assert!(items.contains(&"pub fn demo_crate::kernel::Widget::create(name: &str) -> Self".to_string()), "{items:#?}");
  assert!(!items.iter().any(|line| line.contains("Secret")), "pub(crate) leaked: {items:#?}");
  assert!(!items.iter().any(|line| line.contains("internal_only")), "pub(crate) method leaked: {items:#?}");
  assert!(!items.iter().any(|line| line.contains("private_field")), "private field leaked: {items:#?}");
  assert!(!items.iter().any(|line| line.contains("Ignored")), "cfg(test) leaked: {items:#?}");
  assert!(!items.iter().any(|line| line.contains("helper_in_test")), "test file leaked: {items:#?}");
}

#[test]
fn extracts_enums_traits_consts_and_macro_exports() {
  let tmp = TempCrate::new("items");
  tmp.write("Cargo.toml", "[package]\nname = \"sample\"\nversion = \"0.1.0\"\n");
  tmp.write(
    "src/lib.rs",
    "#[macro_export]\nmacro_rules! my_macro { () => {}; }\npub const LIMIT: usize = 8;\npub enum Mode { Fast, Slow(u32) }\npub trait Runner { type Output; fn run(&self) -> Self::Output; }\n",
  );

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(items.contains(&"pub macro sample::my_macro!".to_string()), "{items:#?}");
  assert!(items.contains(&"pub const sample::LIMIT: usize".to_string()), "{items:#?}");
  assert!(items.contains(&"pub enum sample::Mode".to_string()), "{items:#?}");
  assert!(items.contains(&"pub sample::Mode::Fast".to_string()), "{items:#?}");
  assert!(items.contains(&"pub sample::Mode::Slow(u32)".to_string()), "{items:#?}");
  assert!(items.contains(&"pub trait sample::Runner".to_string()), "{items:#?}");
  assert!(items.contains(&"pub type sample::Runner::Output".to_string()), "{items:#?}");
  assert!(items.contains(&"pub fn sample::Runner::run(&self) -> Self::Output".to_string()), "{items:#?}");
}

#[test]
fn a_reexport_includes_every_configuration_of_a_type() {
  let tmp = TempCrate::new("cfg-alternatives");
  tmp.write("Cargo.toml", "[package]\nname = \"demo\"\n");
  tmp.write(
    "src/lib.rs",
    "#[cfg(feature = \"std\")]\n#[path = \"std_model.rs\"]\nmod model;\n\
     #[cfg(not(feature = \"std\"))]\n#[path = \"embedded_model.rs\"]\nmod model;\n\
     pub use model::Model;\n",
  );
  tmp.write("src/std_model.rs", "pub struct Model;\nimpl Model { pub fn std_method(&self) {} }\n");
  tmp.write("src/embedded_model.rs", "pub struct Model;\nimpl Model { pub fn embedded_method(&self) {} }\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  for method in ["std_method", "embedded_method"] {
    let api = format!("pub fn demo::Model::{method}(&self)");
    assert!(items.contains(&api), "missing {api}; found {items:?}");
  }
}

#[test]
fn unresolved_module_is_an_error_instead_of_an_empty_api() {
  let tmp = TempCrate::new("missing-module");
  tmp.write("src/lib.rs", "pub mod missing;\n");

  let error = pub_api::collect_crate(tmp.path()).expect_err("missing module must fail");
  assert!(error.contains("src/lib.rs:1: could not load module `missing`"), "{error}");
}

#[test]
fn a_cfg_gated_module_without_a_file_is_skipped() {
  let tmp = TempCrate::new("cfg-missing");
  tmp.write("Cargo.toml", "[package]\nname = \"demo\"\n");
  tmp.write("src/lib.rs", "#[cfg(feature = \"absent\")]\npub mod gone;\npub struct Kept;\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert_eq!(items, vec!["pub struct demo::Kept".to_string()]);
}

#[test]
fn a_file_gated_by_inner_cfg_test_is_not_public_api() {
  let tmp = TempCrate::new("test-files");
  tmp.write("Cargo.toml", "[package]\nname = \"demo\"\n");
  tmp.write("src/lib.rs", "pub mod gated;\npub struct Kept;\n");
  tmp.write("src/gated.rs", "#![cfg(test)]\npub struct FromGated;\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert_eq!(items, vec!["pub struct demo::Kept".to_string()]);
}

#[test]
fn a_trait_with_the_same_name_keeps_the_methods_of_the_type() {
  let tmp = TempCrate::new("trait-shadow");
  tmp.write("Cargo.toml", "[package]\nname = \"demo\"\n");
  tmp.write("src/lib.rs", "mod value;\nmod ops;\nmod other;\npub use value::Widget;\n");
  tmp.write("src/value.rs", "pub struct Widget;\n");
  tmp.write("src/ops.rs", "impl crate::value::Widget { pub fn extra(&self) {} }\n");
  tmp.write("src/other.rs", "pub trait Widget {}\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(items.contains(&"pub fn demo::Widget::extra(&self)".to_string()), "{items:#?}");
}

#[test]
fn a_dyn_impl_belongs_to_the_principal_trait_whatever_the_bound_order() {
  let tmp = TempCrate::new("dyn-principal");
  tmp.write("Cargo.toml", "[package]\nname = \"demo\"\n");
  tmp.write("src/lib.rs", "mod ops;\npub trait Runner {}\n");
  tmp.write("src/ops.rs", "impl dyn Send + crate::Runner { pub fn extra(&self) {} }\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(items.contains(&"pub fn demo::Runner::extra(&self)".to_string()), "{items:#?}");
}

#[test]
fn locations_distinguish_declarations_and_attach_impls_to_the_reexport() {
  let tmp = TempCrate::new("locations");
  tmp.write("Cargo.toml", "[package]\nname = \"coverage\"\n");
  tmp.write("src/lib.rs", "\npub mod api;\n");
  tmp.write("src/api.rs", "mod leaf;\npub use leaf::Widget;\npub type Size = usize;\n");
  tmp.write("src/api/leaf.rs", "pub struct Widget;\n\nimpl Widget {\n  pub fn create() -> Self { Self }\n}\n");
  let items = pub_api::collect_crate_locations(tmp.path()).expect("locations");

  for (api, path, line) in [
    ("pub mod coverage::api", "src/lib.rs", 2),
    ("pub struct coverage::api::Widget", "src/api/leaf.rs", 1),
    ("pub fn coverage::api::Widget::create() -> Self", "src/api/leaf.rs", 4),
    ("pub type coverage::api::Size = usize", "src/api.rs", 3),
  ] {
    let locations = items.get(api).unwrap_or_else(|| panic!("missing {api}"));
    assert_eq!(locations.iter().next(), Some(&(tmp.path().join(path), line)), "{api}");
  }
}

#[test]
fn cyclic_pub_use_does_not_recurse_infinitely() {
  let tmp = TempCrate::new("cycle");
  tmp.write("Cargo.toml", "[package]\nname = \"cyc\"\nversion = \"0.1.0\"\n");
  tmp.write("src/lib.rs", "pub mod a;\npub mod b;\n");
  tmp.write("src/a.rs", "pub use crate::b::X;\n");
  tmp.write("src/b.rs", "pub use crate::a::X;\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");
  assert!(items.contains(&"pub mod cyc::a".to_string()), "{items:#?}");
  assert!(items.contains(&"pub mod cyc::b".to_string()), "{items:#?}");
}

#[test]
fn methods_in_an_impl_in_another_module_belong_to_the_type() {
  let tmp = TempCrate::new("cross-impl");
  tmp.write("Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n");
  tmp.write("src/lib.rs", "pub mod kernel;\npub mod adaptor;\n");
  tmp.write("src/kernel.rs", "mod handle_value;\npub use handle_value::Handle;\npub struct Twin;\n");
  tmp.write("src/kernel/handle_value.rs", "pub struct Handle;\nimpl Handle { pub fn tell(&self) {} }\n");
  tmp.write(
    "src/adaptor.rs",
    "use crate::kernel::Handle;\nimpl Handle { pub fn ask(&self) {} }\nstruct Twin;\nimpl Twin { pub fn private_twin(&self) {} }\n",
  );

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(items.contains(&"pub fn demo::kernel::Handle::tell(&self)".to_string()), "{items:#?}");
  assert!(items.contains(&"pub fn demo::kernel::Handle::ask(&self)".to_string()), "{items:#?}");
  // Two types are named `Twin`, so an impl outside the defining module is not attributed.
  assert!(!items.iter().any(|line| line.contains("private_twin")), "{items:#?}");
}

#[test]
fn where_clauses_and_supertraits_are_part_of_the_line() {
  let tmp = TempCrate::new("bounds");
  tmp.write("Cargo.toml", "[package]\nname = \"bounds\"\nversion = \"0.1.0\"\n");
  tmp.write(
    "src/lib.rs",
    "pub fn make<F>(factory: F) -> u8 where F: Fn() -> u8 + Clone { factory() }\npub trait Sub: Clone + Send {}\npub struct Wrap<T>(pub T) where T: Copy;\n",
  );

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(
    items.contains(&"pub fn bounds::make<F>(factory: F) -> u8 where F: Fn() -> u8 + Clone".to_string()),
    "{items:#?}"
  );
  assert!(items.contains(&"pub trait bounds::Sub: Clone + Send".to_string()), "{items:#?}");
  assert!(items.contains(&"pub struct bounds::Wrap<T> where T: Copy".to_string()), "{items:#?}");
}

#[test]
fn a_module_reexported_inside_itself_does_not_recurse_infinitely() {
  let tmp = TempCrate::new("alias-cycle");
  tmp.write("Cargo.toml", "[package]\nname = \"loopy\"\nversion = \"0.1.0\"\n");
  tmp.write("src/lib.rs", "pub mod a;\n");
  tmp.write("src/a.rs", "pub mod b;\npub use crate::a as again;\npub struct X;\n");
  tmp.write("src/a/b.rs", "pub use super::*;\npub struct Y;\n");

  let items = pub_api::collect_crate(tmp.path()).expect("collect");

  assert!(items.contains(&"pub struct loopy::a::X".to_string()), "{items:#?}");
  assert!(items.contains(&"pub struct loopy::a::b::Y".to_string()), "{items:#?}");
}

#[test]
fn temp_crate_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempCrate::new("collision-sandbox");
  let existing = sandbox.path().join(format!("syn-check-pub-api-dup-{}-0", process::id()));
  fs::create_dir(&existing).expect("create pre-existing dir");
  let sentinel = existing.join("sentinel.txt");
  fs::write(&sentinel, "keep").expect("write sentinel");

  let allocated_path = {
    let allocated = TempCrate::new_in(sandbox.path(), "dup");
    assert_ne!(allocated.path(), existing);
    assert!(allocated.path().join("src").is_dir());
    assert_eq!(fs::read_to_string(&sentinel).expect("read sentinel"), "keep");
    allocated.path().to_path_buf()
  };

  assert!(!allocated_path.exists());
  assert!(existing.is_dir());
  assert_eq!(fs::read_to_string(&sentinel).expect("sentinel survives drop"), "keep");
}
