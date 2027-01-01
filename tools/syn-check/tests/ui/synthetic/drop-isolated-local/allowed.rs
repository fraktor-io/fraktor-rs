//! Nothing here is a finding.

impl<T: PartialEq + Debug, K: PartialEq, N: Copy, S: Into<String>> Stage<T, K, N, S> {
  // No user value is taken
  fn borrows(&self, value: &T, error: &ActorError) {
    assert!(self.is_open());
    format!("{value:?}");
    error.text();
  }

  fn plain(id: u64, name: String, to: ActorRef<T>, weak: Weak<T>, limit: N, label: S) {
    assert!(id > 0);
  }

  fn guarded_by_the_caller(value: UserValue<T>, values: DropOneByOne<Vec<T>>) {
    assert!(self.is_open());
  }

  // Guarded first
  fn user_value(error: ActorError) {
    let error = UserValue::new(error);
    report(error.text());
    hand_over(error.into_inner());
  }

  fn one_by_one(error: ActorError) {
    let error = DropOneByOne(Some(error));
    assert!(error.is_some());
  }

  fn each_by_itself(key: K, value: T) {
    let (key, value) = (UserValue::new(key), UserValue::new(value));
    assert!(self.is_open());
  }

  fn converted_inside_the_guard(f: Box<dyn Fn(&T) -> K>, limit: u64) {
    let f = UserValue::new(Arc::from(f));
    assert!(limit > 0);
  }

  fn into_parts(error: ActorError) {
    let (message, cause_type, cause) = ActorError::into_parts(error);
    assert!(self.is_open());
  }

  fn taken_apart_into_a_guard(result: Result<T, ActorError>) {
    match result {
      | Ok(value) => self.push(value),
      | Err(error) => {
        let error = UserValue::new(error);
        self.report(error.text());
      },
    }
  }

  // Nothing that the rule knows can panic
  fn hands_on(value: T) {
    self.push(value);
  }

  fn makes_a_text_of_another(value: T, id: u64) {
    format!("{id} {{value}} {}", id);
    id.to_string();
    self.push(value);
  }

  fn makes_a_text_of_a_part(values: Vec<T>) {
    format!("{}", values.len());
    self.push_all(values);
  }

  fn text_with_an_argument(error: ActorError, fields: &Fields) {
    fields.text(1);
    self.fail(error);
  }

  // A comparison counts below the operators of the stream kernel only
  fn compares(value: T, other: &T) -> bool {
    value == *other
  }
}
