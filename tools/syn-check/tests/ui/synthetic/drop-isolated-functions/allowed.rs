//! Nothing here is a finding.

type Notify = Arc<dyn Fn(u64) + Send + Sync>;
type Plain = fn(u64);

// Each value has a guard
struct Guarded<T> {
  first: UserValue<Notify>,
  second: UserValue<Arc<dyn Fn(&T) + Send + Sync>>,
  matcher: UserValue<CompletionMatcher>,
  value: DropOneByOne<Option<T>>,
  kept: Option<UserValue<T>>,
}

// The last one without a guard drops alone
struct OneLeft<T> {
  first: UserValue<Notify>,
  second: Notify,
  value: UserValue<T>,
}

// One value
struct Alone {
  notify: Notify,
  limit: usize,
  target: ActorRef<Message>,
  marker: PhantomData<fn() -> Message>,
}

// No function of the user
struct Values<T> {
  first: T,
  second: T,
}

struct Pointers<'a, T> {
  first: fn(&T),
  second: &'a dyn Fn(&T),
  third: Weak<dyn Fn(&T)>,
  fourth: Plain,
  value: T,
}

// Each variant is alone
enum Step<T> {
  Run(Box<dyn FnOnce() -> T>),
  Done(T),
}

fn guarded<T>(f: impl Fn(&T), value: T) -> impl Fn() {
  let (f, value) = (UserValue::new(f), UserValue::new(value));
  move || f(&value)
}

fn one_left<T>(f: impl Fn(&T), value: T) -> impl Fn() {
  let value = UserValue::new(value);
  move || f(&value)
}

fn takes_one<T>(f: impl Fn(u64), value: T) -> impl Fn(u64) {
  store(value);
  move |id| f(id)
}

fn each_has_its_closure(f: impl Fn(u64), g: impl Fn(u64)) {
  register(move |id| f(id));
  register(move |id| g(id));
}

fn two_values<T>(first: T, second: T) -> impl FnOnce() -> (T, T) {
  move || (first, second)
}

fn borrows(f: impl Fn(u64), g: impl Fn(u64)) {
  run(|id| {
    f(id);
    g(id);
  });
}

fn another_member(f: impl Fn(u64), g: impl Fn(u64)) -> impl Fn(u64) {
  store(g);
  move |id| f(id.g)
}
