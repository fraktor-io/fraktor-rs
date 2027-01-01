//! Each marked line has one finding for each name.

impl<T: PartialEq + Debug> Probe<T> {
  // Takers
  fn next_signal(&mut self) -> Option<ProbeSignal<T>> { //~ next_signal
    lock(&self.signals).pop_front()
  }

  pub(crate) fn pop(&self) -> Option<Box<dyn Any + Send>> { //~ pop
    self.lock().pop_front()
  }

  pub(super) fn decode_messages(&self) -> std::vec::Vec<Message> { //~ decode_messages
    self.records.iter().map(decode).collect()
  }

  fn until<R>(self, look: impl Fn() -> Option<R>) -> Option<R> { //~ until
    look()
  }

  fn nested(self: Pin<&mut Self>) -> Option<DropOneByOne<Vec<Vec<T>>>> {
    None
  }

  fn beside_a_guard(&self) -> Vec<(UserValue<T>, T)> { //~ beside_a_guard
    Vec::new()
  }

  // Expectations
  pub fn expect_next(&mut self, expected: T) -> &mut Self { //~ expected
    match self.next_event() {
      | Some(actual) => assert_eq!(actual, expected),
      | other => panic!("expected onNext({expected:?}), got {other:?}"),
    }
    self
  }

  pub fn expect_captured(&mut self, expected: T) { //~ expected
    unreachable!("{expected:?}")
  }

  pub fn expect_ignored(&mut self, _expected: T, _: T) { //~ _expected _
    assert!(self.is_done());
  }

  pub fn receive_guarded_late<M: Debug>(&self, message: M) { //~ message
    let text = format!("{message:?}");
    let _message = UserValue::new(message);
    self.text().expect(&text);
  }

  pub fn request_next_within(&mut self, max: Duration, mut element: T) { //~ element
    self.take(max, &mut element).unwrap();
  }

  pub fn expect_next_n(&mut self, all: impl IntoIterator<Item = T>) { //~ all
    for expected in all {
      assert_ne!(self.take(), Some(expected));
    }
  }

  pub fn expect_pairs(&mut self, all: impl Debug + IntoIterator<Item = (u64, T)>, count: usize) { //~ all
    let others = DropOneByOne(Vec::from_iter(self.pairs()));
    assert!(others.into_iter().eq(all));
  }

  pub fn expect_any<I>(&mut self, all: I) //~ all
  where
    I: IntoIterator<Item = T>,
  {
    // `matches!` takes a pattern, which is no expression.
    assert!(matches!(self.take(), Some(found) if all.into_iter().any(|one| one == found)));
  }

  fn expect_in_closure(&self, expected: T) { //~ expected
    self.wait(|found| {
      if found != &expected {
        std::panic!("found {found:?}");
      }
    });
  }

  // Collectors
  pub fn receive_within(&self, count: usize) -> Vec<SubscriberEvent<T>> { //~ receive_within
    (0..count).map(|_| self.next_event().unwrap()).collect()
  }

  pub fn fish_for_message(&self, count: usize) -> Vec<T> { //~ fish_for_message
    let mut seen = Vec::new();
    while seen.len() < count {
      seen.push(self.next_event().expect("an event"));
    }
    seen
  }
}

impl<T> Expectation<T> for Probe<T> {
  // The body belongs to this file, so a trait is no excuse here.
  fn expect_reply(&mut self, expected: T) { //~ expected
    assert!(self.take() == Some(expected));
  }
}

trait Receive<R> {
  fn receive_reply(&mut self, expected: R) { //~ expected
    assert!(self.take() == Some(expected));
  }
}

pub fn expect_all<T>(probe: &Probe<T>) -> Vec<T> { //~ expect_all
  fn expect_one<U>(expected: U) { //~ expected
    assert!(is_ready(&expected));
  }
  vec![probe.take().unwrap()]
}
