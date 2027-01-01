//! Each marked line has one finding for each name.

impl<T: PartialEq + Debug, K: PartialEq> Stage<T, K> {
  // What is a user value
  fn type_parameter(value: T) { //~ value
    panic!("full");
  }

  fn container(values: Vec<T>, limit: usize) { //~ values
    assert!(limit > 0);
  }

  fn function_value(mut f: impl FnMut(T), limit: usize) { //~ f
    assert_ne!(limit, 0);
  }

  fn boxed_function(f: Box<dyn Fn(&T) -> K>, limit: usize) { //~ f
    assert!(limit > 0);
  }

  fn bounded_function<F>(f: F, limit: usize) //~ f
  where
    F: Fn(u8),
  {
    assert!(limit > 0);
  }

  fn failure(error: ActorError, limit: usize) { //~ error
    assert_eq!(limit, 1);
  }

  fn objects(boxed: Box<dyn Any + Send>, work: impl Future<Output = ()>) { //~ boxed work
    panic!();
  }

  fn iterator(values: impl IntoIterator<Item = T>, limit: usize) { //~ values
    assert!(limit > 0);
  }

  // What can panic
  fn formats(value: T) -> String { //~ value
    format!("{value:?}")
  }

  fn formats_argument(value: T, out: &mut String) { //~ value
    write!(out, "{:?}", value);
  }

  fn makes_a_text(value: T) -> String { //~ value
    value.to_string()
  }

  fn asserts_in_a_closure(value: T) { //~ value
    self.with(|state| assert!(state.is_open()));
  }

  fn asserts_in_another_macro(value: T) { //~ value
    select!(ready => panic!("no step"));
  }

  // The text of a failure that a pattern takes out of the parameter
  fn taken_apart(result: Result<T, ActorError>) { //~ result
    match result {
      | Ok(value) => self.push(value),
      | Err(error) => self.report(error.text()),
    }
  }

  // The first use is no guard
  fn guards_one_only(key: K, value: T) { //~ value
    let key = UserValue::new(key);
    assert!(self.is_open());
  }

  fn guards_too_late(value: T) { //~ value
    self.look_at(&value);
    let value = UserValue::new(value);
    assert!(self.is_open());
  }

  fn another_constructor(value: T) { //~ value
    let value = Slot::new(value);
    assert!(self.is_open());
  }

  // The order in the source counts, not what runs
  fn given_away_first(value: T) { //~ value
    self.push(value);
    assert!(self.is_open());
  }
}

trait Default {
  fn provided<T>(value: T) { //~ value
    panic!();
  }
}

fn outer() {
  fn nested<T>(value: T) { //~ value
    panic!();
  }
}
