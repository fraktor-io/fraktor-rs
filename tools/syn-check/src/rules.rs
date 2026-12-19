use crate::rule::Rule;

mod ambiguous_suffix;
mod cfg_std_forbid;
pub(crate) mod function_complexity;
mod inline_qualified_path;
pub(crate) mod internal_pub_fn;
mod lock_callback;
mod mod_file;
mod module_examples;
mod module_wiring;
mod no_compat_shim;
mod port_adaptor_boundary;
mod rustdoc;
mod tell_self_sender;
mod tests_location;
mod type_per_file;
mod use_placement;

/// Every rule, in the order the reports list them.
pub(crate) fn all() -> Vec<Box<dyn Rule>> {
  vec![
    Box::new(mod_file::ModFile),
    Box::new(module_examples::ModuleExamples),
    Box::new(type_per_file::TypePerFile),
    Box::new(type_per_file::TypeFileName),
    Box::new(tests_location::TestsLocation),
    Box::new(use_placement::UsePlacement),
    Box::new(ambiguous_suffix::AmbiguousSuffix),
    Box::new(rustdoc::Rustdoc),
    Box::new(module_wiring::ModuleWiring),
    Box::new(port_adaptor_boundary::PortAdaptorBoundary),
    Box::new(cfg_std_forbid::CfgStdForbid),
    Box::new(lock_callback::LockCallback),
    Box::new(inline_qualified_path::InlineQualifiedPath),
    Box::new(internal_pub_fn::InternalPubFn),
    Box::new(tell_self_sender::TellSelfSender),
    Box::new(no_compat_shim::NoCompatShim),
  ]
}
