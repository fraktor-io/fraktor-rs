fn owner_example() -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
  Ok(())
}

fn crate_roots(x: alloc::sync::Arc<u8>) -> std::io::Result<crate::kernel::actor::ActorRef> {
  let _ = ::core::mem::take(&mut 0usize);
  let _ = std::sync::Mutex::new(x);
  let _ = tokio::time::timeout();
  fraktor_actor_port::define_execution_host!(Dummy);
  unimplemented!()
}

fn deep_module_path() -> kernel::actor::supervision::ActorError {
  unimplemented!()
}

fn qself_forbidden<T: core::fmt::Debug>(value: &T, f: &mut fmt::Formatter<'_>) -> fmt::Result {
  <T as core::fmt::Debug>::fmt(value, f)
}
