use crate::rule::Rule;

mod ambiguous_suffix;
mod body_uses;
pub(crate) mod cfg_std_forbid;
mod direct_context_id;
pub(crate) mod drop_isolated_field;
pub(crate) mod drop_isolated_functions;
pub(crate) mod drop_isolated_local;
pub(crate) mod drop_isolated_unwind;
pub(crate) mod exception_type_name;
pub(crate) mod function_complexity;
pub(crate) mod generic_exception_usage;
mod guarded_names;
mod hand_over_order;
mod inline_qualified_path;
pub(crate) mod internal_pub_fn;
mod lock_callback;
mod mod_file;
mod module_examples;
pub(crate) mod module_wiring;
mod no_compat_shim;
mod out_of_guard;
mod port_adaptor_boundary;
mod raw_mdc_key_literal;
mod rustdoc;
mod tell_self_sender;
pub(crate) mod testkit_assertion_drop;
mod tests_location;
pub(crate) mod type_per_file;
mod use_placement;
mod user_params;

/// Every rule, in the order the reports list them.
pub(crate) fn all() -> Vec<Box<dyn Rule>> {
  vec![
    Box::new(mod_file::ModFile),
    Box::new(module_examples::ModuleExamples),
    Box::new(type_per_file::TypePerFile),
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
    Box::new(hand_over_order::HandOverOrder),
    Box::new(drop_isolated_field::DropIsolatedField),
    Box::new(testkit_assertion_drop::TestkitAssertionDrop),
    Box::new(drop_isolated_local::DropIsolatedLocal),
    Box::new(drop_isolated_functions::DropIsolatedFunctions),
    Box::new(drop_isolated_unwind::DropIsolatedUnwind),
    Box::new(exception_type_name::ExceptionTypeName),
    Box::new(generic_exception_usage::GenericExceptionUsage),
    Box::new(direct_context_id::DirectContextId),
    Box::new(raw_mdc_key_literal::RawMdcKeyLiteral),
  ]
}
