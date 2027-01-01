//! No line is a finding.

impl<T: PartialEq + Debug> Probe<T> {
  // Takers
  fn next_signal(&mut self) -> DropOneByOne<Option<ProbeSignal<T>>> {
    DropOneByOne(lock(&self.signals).pop_front())
  }

  /// The caller owns the value.
  pub fn receive_one(&mut self) -> Option<T> {
    self.next_signal().into_inner()
  }

  fn each(&self) -> Vec<UserValue<T>> {
    Vec::new()
  }

  fn borrowed(&self) -> Option<&T> {
    self.last.as_ref()
  }

  fn children(&self) -> Vec<ActorRef<T>> {
    Vec::new()
  }

  fn within_end(&self) -> Option<Instant> {
    None
  }

  /// No method takes this from a probe.
  fn first(values: Vec<T>) -> Option<T> {
    values.into_iter().next()
  }

  // Expectations
  pub fn expect_next(&mut self, expected: T) -> &mut Self {
    let expected = UserValue::new(expected);
    match self.next_signal().as_ref() {
      | Some(ProbeSignal::Next(actual)) => assert_eq!(*actual, *expected),
      | other => panic!("expected onNext({:?}), got {other:?}", *expected),
    }
    self
  }

  pub fn expect_optional(&mut self, expected: T) {
    let expected = kernel::drop_one_by_one::DropOneByOne(Some(expected));
    assert!(self.next_signal().0 == expected.0);
  }

  pub fn expect_inline(&mut self, expected: T) {
    assert!(self.holds(&UserValue::<T>::new(expected)), "{{expected}} is no capture");
  }

  pub fn expect_next_n(&mut self, all: impl IntoIterator<Item = T>) {
    for expected in DropOneByOne(Vec::from_iter(all)) {
      assert!(self.holds(&expected));
    }
  }

  /// Nothing here can panic with the value at hand, and the callee guards it.
  pub fn request_next(&mut self, expected: T) -> &mut Self {
    self.request(1).expect_next(expected)
  }

  pub fn expect_event_after(&mut self, expected: T) -> T {
    // `expect_event` and `unwrap_or` are other methods than `expect` and `unwrap`.
    self.expect_event().unwrap_or(expected)
  }

  /// A reference, a function and a plain value own no value of the user.
  pub fn expect_with(&mut self, expected: &T, all: impl IntoIterator<Item = &'static T>, pick: impl FnOnce(&T), n: u64) {
    assert!(self.holds(expected), "{n}");
  }

  /// Another name than that of an expectation.
  pub fn publish(&mut self, element: T) {
    assert!(self.offer(element));
  }

  // Collectors
  pub fn receive_within(&self, count: usize) -> Vec<T> {
    let mut received = DropOneByOne(Vec::with_capacity(count));
    while received.len() < count {
      received.push(self.take().expect("an element"));
    }
    received.into_inner()
  }

  pub fn receive_all(&self, count: usize) -> Vec<T> {
    self.receive_all_for(count).into_inner()
  }

  pub fn expect_requests(&self) -> Vec<u64> {
    vec![self.requests().unwrap()]
  }
}

/// The trait decides what its methods return.
impl<T> ActorContext<T> for Probe<T> {
  fn take_behavior_on_failure(&mut self) -> Option<Behavior<T>> {
    self.on_failure.take()
  }
}

trait Context<T> {
  fn take(&mut self) -> Option<T> {
    None
  }
}

/// `T` is a type of this file here, no parameter.
impl Plain {
  fn take(&mut self) -> Option<T> {
    None
  }

  pub fn expect_plain(&mut self, expected: T) {
    fn inner() {
      panic!("a nested function has its own body");
    }
    self.compare(expected);
  }
}
