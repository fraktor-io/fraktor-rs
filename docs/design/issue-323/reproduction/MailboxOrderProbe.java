import com.typesafe.config.ConfigFactory;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.pekko.actor.AbstractActorWithStash;
import org.apache.pekko.actor.ActorRef;
import org.apache.pekko.actor.ActorSystemImpl;
import org.apache.pekko.actor.ActorSystem;
import org.apache.pekko.actor.ActorCell;
import org.apache.pekko.actor.ActorRefWithCell;
import org.apache.pekko.actor.DeadLetter;
import org.apache.pekko.actor.Props;
import org.apache.pekko.actor.SuppressedDeadLetter;
import org.apache.pekko.dispatch.Envelope;
import org.apache.pekko.dispatch.Mailbox;
import org.apache.pekko.dispatch.sysmsg.Resume;
import org.apache.pekko.dispatch.sysmsg.Recreate;
import org.apache.pekko.dispatch.sysmsg.Create;
import org.apache.pekko.dispatch.sysmsg.Suspend;
import org.apache.pekko.dispatch.sysmsg.SystemMessage;
import org.apache.pekko.dispatch.sysmsg.Terminate;
import scala.runtime.BoxedUnit;

public final class MailboxOrderProbe {
  static final class Probe {
    final CountDownLatch started = new CountDownLatch(1);
    final List<String> events = new ArrayList<>();
    final List<Object> received = new ArrayList<>();
    final Map<SystemMessage, String> names = new IdentityHashMap<>();
    final List<SystemMessage> duringStop = new ArrayList<>();
    Mailbox mailbox;
    ActorRef owner;
    ActorRef sender;
    ActorRef deadLetters;
    int stops;
    boolean hookFails;
    boolean lateDuringCleanup;

    <T extends SystemMessage> T named(T message, String name) {
      names.put(message, name);
      return message;
    }

    void record(Object event) {
      if (event instanceof DeadLetter letter &&
          (letter.recipient().equals(owner) || letter.sender().equals(owner) || names.containsKey(letter.message()))) {
        Object payload = letter.message();
        check(letter.recipient().equals(owner), "wrong ordinary recipient: " + letter);
        check(letter.sender().equals(payload instanceof SystemMessage ? owner : sender),
            "wrong ordinary sender: " + letter);
        check(!(payload instanceof Terminate), "Terminate was not suppressed");
        String id = payload instanceof SystemMessage ? names.get(payload) : payload.toString();
        events.add(id);
        if ("queued1".equals(id) && lateDuringCleanup) {
          mailbox.systemEnqueue(owner, named(new Recreate(new Exception("closed")), "closed"));
        }
      } else if (event instanceof SuppressedDeadLetter letter &&
          (letter.sender().equals(owner) || names.containsKey(letter.message()))) {
        check(letter.sender().equals(owner) && letter.recipient().equals(deadLetters),
            "wrong suppressed address: " + letter);
        check(letter.message() instanceof Terminate, "unexpected suppressed kind: " + letter);
        events.add("suppressed:" + names.get(letter.message()));
      }
    }
  }

  public static final class Stasher extends AbstractActorWithStash {
    private final Probe probe;
    Stasher(Probe probe) { this.probe = probe; }

    @Override public void preStart() { probe.started.countDown(); }

    @Override public Receive createReceive() {
      return receiveBuilder().matchAny(message -> {
        probe.received.add(message);
        stash();
      }).build();
    }

    @Override public void postStop() throws Exception {
      probe.stops++;
      for (SystemMessage message : probe.duringStop) {
        probe.mailbox.systemEnqueue(getSelf(), message);
      }
      super.postStop();
      if (probe.hookFails) {
        throw new IllegalStateException("probe postStop failure after unstash");
      }
    }
  }

  static void check(boolean condition, Object diagnostic) {
    if (!condition) throw new AssertionError(diagnostic);
  }

  static void runCase(ActorSystemImpl system, String name, boolean mixed, boolean hookFails, boolean lateDuringCleanup)
      throws Exception {
    Probe p = new Probe();
    p.hookFails = hookFails;
    p.lateDuringCleanup = lateDuringCleanup;
    p.sender = system.provider().guardian();
    p.deadLetters = system.deadLetters();
    var owner = (ActorRefWithCell) system.actorOf(
        Props.create(Stasher.class, () -> new Stasher(p)).withMailbox("bounded3"), name);
    p.owner = owner;
    check(p.started.await(10, TimeUnit.SECONDS), "actor did not start");
    p.mailbox = ((ActorCell) owner.underlying()).mailbox();
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (p.mailbox.isScheduled() && System.nanoTime() < deadline) Thread.sleep(1);
    check(!p.mailbox.isScheduled(), "startup mailbox was not idle");

    var collector = system.provider().guardian().underlying().addFunctionRef((sender, message) -> {
      p.record(message);
      return BoxedUnit.UNIT;
    }, "probe-" + name);
    system.eventStream().subscribe(collector, DeadLetter.class);
    system.eventStream().subscribe(collector, SuppressedDeadLetter.class);
    try {
      for (String text : List.of("a", "b", "c")) {
        p.mailbox.enqueue(owner, Envelope.apply(text, p.sender, system));
      }
      p.mailbox.run();
      check(p.received.equals(List.of("a", "b", "c")), p.received);
      for (String text : List.of("late1", "late2")) {
        p.mailbox.enqueue(owner, Envelope.apply(text, p.sender, system));
      }
      if (mixed) {
        p.duringStop.add(p.named(new Create(scala.Option.empty()), "queued1"));
        p.duringStop.add(p.named(new Suspend(), "queued2"));
      }
      p.mailbox.systemEnqueue(owner, p.named(new Terminate(), "stop"));
      p.mailbox.systemEnqueue(owner, p.named(new Resume(null), "batch1"));
      if (mixed) {
        p.mailbox.systemEnqueue(owner, p.named(new Resume(new Exception("batch2")), "batch2"));
        p.mailbox.systemEnqueue(owner, p.named(new Terminate(), "batchStop"));
      }
      p.mailbox.run();
      check(p.mailbox.isClosed() && p.stops == 1, "stop did not finish exactly once");
      check(p.received.equals(List.of("a", "b", "c")), p.received);

      var expected = new ArrayList<>(mixed
          ? List.of("b", "a", "queued1", "queued2", "c", "late1", "late2",
              "batch1", "batch2", "suppressed:batchStop")
          : List.of("b", "a", "c", "late1", "late2", "batch1"));
      if (lateDuringCleanup) expected.add(expected.indexOf("queued1") + 1, "closed");
      check(p.events.equals(expected), name + " " + p.events);
      System.out.println(name + " observed " + p.events);
      p.mailbox.systemEnqueue(owner, p.named(new Recreate(new Exception("afterRun")), "afterRun"));
      var withClosed = new ArrayList<>(expected);
      withClosed.add("afterRun");
      check(p.events.equals(withClosed), name + " " + p.events);
      System.out.println(name + " plus post-close " + p.events);
    } finally {
      system.eventStream().unsubscribe(collector);
      system.provider().guardian().underlying().removeFunctionRef(collector);
    }
  }

  public static void main(String[] args) throws Exception {
    var cfg = ConfigFactory.parseString("""
        pekko.loglevel = OFF
        pekko.log-dead-letters = off
        bounded3 {
          mailbox-type = "org.apache.pekko.dispatch.BoundedDequeBasedMailbox"
          mailbox-capacity = 3
          mailbox-push-timeout-time = 0s
          stash-capacity = 20
        }
        """);
    var system = (ActorSystemImpl) ActorSystem.create("MailboxOrderProbe", cfg);
    try {
      runCase(system, "baseline", false, false, false);
      runCase(system, "mixed", true, false, false);
      runCase(system, "failedHook", true, true, false);
      runCase(system, "duringCleanup", true, false, true);
    } finally {
      system.terminate();
      system.getWhenTerminated().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }
  }
}
