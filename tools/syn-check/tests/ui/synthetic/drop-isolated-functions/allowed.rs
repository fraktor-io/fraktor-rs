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

// One field that holds a guard for each value, or one value
struct GuardedPairs<P: Fn(), T> {
  each: (UserValue<P>, UserValue<T>),
  around: UserValue<(P, T)>,
  optional: DropOneByOne<Option<(P, T)>>,
  both: [UserValue<P>; 2],
  nested: ((UserValue<P>, DropOneByOne<Option<T>>), UserValue<T>),
}

struct OneLeftInAPair<P: Fn(), T> {
  pair: (P, UserValue<T>),
}

struct FunctionAndNumber {
  pair: (Notify, usize, ActorRef<Message>),
}

struct OneElement {
  one: [Notify; 1],
}

struct PairOfValues<T> {
  pair: (T, T),
  both: [T; 2],
}

struct PairOfPointers<'a, T> {
  pair: (&'a dyn Fn(&T), T),
  plain: [Plain; 2],
  marker: PhantomData<(Notify, T)>,
  signature: fn((Notify, T)) -> (Notify, T),
}

struct PairOfCopies<F: Fn() + Copy, T> {
  pair: (F, T),
  both: [F; 2],
}

/// Only one of the two is there.
struct Either<T> {
  either: Result<Notify, T>,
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

fn guarded_names<F: Fn(), M>(f: Notify, matcher: CompletionMatcher, boxed: Box<F>, message: M) -> impl Fn() {
  let (f, matcher) = (UserValue::new(f), UserValue::new(matcher));
  let (boxed, message) = (UserValue::new(boxed), DropOneByOne(Some(message)));
  move || run(&f, &matcher, &boxed, &message)
}

// The guards are outside the closure that takes them
fn guarded_in_a_block<T>(f: impl Fn(&T), value: T) {
  run(|| {
    let (f, value) = (UserValue::new(f), UserValue::new(value));
    spawn(move || f(&value));
  });
}

fn the_other_one_inside<T>(f: impl Fn(&T), value: T) -> impl FnOnce() {
  let f = UserValue::new(f);
  move || f(&UserValue::new(value))
}

// A reference and a plain function hold no user value
fn owns_one(f: &Notify, matcher: &CompletionMatcher, plain: Plain, g: Notify) -> impl Fn(u64) {
  move |id| run(f, matcher, plain, &g, id)
}

// A function that is `Copy` has no `Drop`
fn copies<F: Fn() + Copy, M>(f: F, boxed: Box<F>, message: M) -> impl Fn() {
  move || run(f, &boxed, &message)
}

fn guarded_for_a_future<T>(f: impl Fn(&T), value: T) -> impl Future<Output = ()> {
  let (f, value) = (UserValue::new(f), UserValue::new(value));
  async move { f(&value) }
}

fn one_left_for_a_future<T>(f: impl Fn(&T), value: T) -> impl Future<Output = ()> {
  let f = UserValue::new(f);
  async move { f(&value) }
}

// Without `move`, as for a closure
fn borrows_in_a_future(f: impl Fn(u64), g: impl Fn(u64)) {
  block_on(async {
    f(1);
    g(1);
  });
}

// The guard gets what the method or the function makes of the value itself
fn guards_what_takes_it(f: impl Fn(&Message), message: Message) -> impl Fn() {
  let message = UserValue::new(message.without_routing_head());
  let f = DropOneByOne(Some(Box::new(f)));
  move || send(&f, &message)
}

async fn takes_one_function(f: impl Fn(u64), limit: u64, target: &ActorRef) {
  f(limit);
}

async fn takes_guarded<T>(f: UserValue<Notify>, g: impl Fn(&T), value: DropOneByOne<Option<T>>) {
  spawn(async move { send(f, g, value) });
}

async fn takes_two_values<T>(first: T, second: T) {
  join(first, second).await;
}

/// The guards are there before the future is.
fn guards_before_the_future<T>(f: impl Fn(T), value: T) -> impl Future<Output = ()> {
  let (f, value) = (UserValue::new(f), UserValue::new(value));
  async move { f(value.into_inner()) }
}

fn copies_without_a_name(f: impl Fn() + Copy, g: impl Fn() + Copy, message: Message) -> impl Fn() {
  move || send(f, g, &message)
}

struct Copies<F: Fn() + Copy, M> {
  f: F,
  message: M,
}
