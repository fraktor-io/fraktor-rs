//! Each marked line is one finding.

struct Queue<M> {
  shared: Arc<Mutex<VecDeque<M>>>, //~ shared
  nested: DropOneByOne<BTreeMap<String, Vec<M>>>, //~ nested
  kept: UserValue<Vec<M>>, //~ kept
  optional: DropOneByOne<Option<Vec<M>>>, //~ optional
  /// One finding, although two collections are unguarded.
  twice: Vec<Vec<M>>, //~ twice
  qualified: alloc::vec::Vec<(u64, M)>, //~ qualified
  array: [BTreeSet<M>; 2], //~ array
}

struct Tasks(u64, HashMap<u64, Box<dyn FnOnce() + Send>>); //~ 1

enum Held<T: Iterator> {
  Empty,
  Any(BinaryHeap<Box<dyn Any + Send>>), //~ 0
  Futures { pending: LinkedList<Pin<Box<dyn Future<Output = ()>>>> }, //~ pending
  Items { items: HashSet<T::Item>, next: Vec<<T as Iterator>::Item> }, //~ items next
  Objects { publishers: Vec<Arc<dyn Publisher<T>>> }, //~ publishers
}

pub(crate) type Handlers = Vec<Box<dyn Fn(u64)>>; //~ Handlers

fn body() {
  struct Local<T> {
    values: Vec<T>, //~ values
  }
}

// #4018: the setups of an actor system, which two panicking drops ended.
#[derive(Clone, Default)]
pub struct ActorSystemSetup {
  setups: BTreeMap<TypeId, Arc<dyn Setup>>, //~ setups
}

struct Kit<T: 'static> {
  effects: VecDeque<Effect<T>>, //~ effects
  stash: Vec<(u64, Envelope)>, //~ stash
  child_failures: Option<Box<Vec<(ActorRef, FailureCause)>>>, //~ child_failures
  chain: Arc<Vec<CauseLink>>, //~ chain
}
