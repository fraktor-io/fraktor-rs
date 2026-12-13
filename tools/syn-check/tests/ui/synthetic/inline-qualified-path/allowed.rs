extern crate alloc;

use core::fmt;
use std::io;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

macro_rules! hygienic_ok {
  ($val:expr) => {
    ::core::result::Result::<_, $crate::kernel::Error>::Ok($val)
  };
}

#[derive(core::fmt::Debug)]
#[cfg(not(target_os = "none"))]
pub(in crate::kernel) struct Allowed {
  value: i32,
}

trait MyTrait {
  type Item;
}

fn idiomatic_two_segment(x: Arc<i32>) -> fmt::Result {
  let _ = Arc::clone(&x);
  let _ = Option::<i32>::None;
  let _ = Ordering::SeqCst;
  let _ = Duration::from_secs(1);
  let _ = String::from("ok");
  let _ = Vec::<u8>::new();
  let _ = super::Helper::new();
  let _ = io::Error::other("msg");
  let _ = hygienic_ok!(1);
  Ok(())
}

fn idiomatic_qself<T: fmt::Debug + MyTrait>(value: &T, f: &mut fmt::Formatter<'_>) -> fmt::Result {
  let _ = <T as MyTrait>::Item::default();
  <T as fmt::Debug>::fmt(value, f)
}

fn io_result_ok() -> io::Result<()> {
  Ok(())
}
