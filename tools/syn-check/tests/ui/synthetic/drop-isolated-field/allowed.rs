//! No line is a finding.

struct Queue<'a, M> {
  shared: Arc<Mutex<DropOneByOne<VecDeque<M>>>>,
  both: DropOneByOne<BTreeMap<String, DropOneByOne<Vec<M>>>>,
  each: Vec<UserValue<M>>,
  refs: Vec<ActorRef<M>>,
  weak: Vec<Weak<M>>,
  marks: Vec<PhantomData<M>>,
  numbers: Vec<u64>,
  extractors: Vec<(TypeId, fn(Message) -> Vec<M>)>,
  on_messages: Arc<dyn Fn(Vec<M>) -> Vec<M>>,
  on_message: fn(Vec<M>),
  /// The owner of the collection drops it.
  borrowed: &'a mut Vec<M>,
  single: Option<M>,
}

/// `M` is a type of this file here, no parameter.
struct Plain {
  values: Vec<M>,
}

type Names = BTreeMap<String, Vec<String>>;

// The fix of #4018.
pub struct ActorSystemSetup {
  setups: DropOneByOne<BTreeMap<TypeId, Arc<dyn Setup>>>,
}

struct Kit<T: 'static> {
  effects: DropOneByOne<VecDeque<Effect<T>>>,
  stash: DropOneByOne<Vec<(u64, Envelope)>>,
  child_failures: Option<Box<DropOneByOne<Vec<(ActorRef, FailureCause)>>>>,
}

fn local<T>(values: Vec<T>) {
  let kept: Vec<T> = values;
}
