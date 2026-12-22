#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use fraktor_actor_port::scheduler::TickOutcome;
#[cfg(not(feature = "test-support"))]
pub(crate) use fraktor_actor_port::scheduler::TickOutcome;
