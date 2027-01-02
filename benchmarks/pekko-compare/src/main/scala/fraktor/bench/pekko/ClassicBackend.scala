// SPDX-License-Identifier: Apache-2.0
package fraktor.bench.pekko

import java.util.concurrent.BlockingQueue
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.Await
import scala.concurrent.duration.FiniteDuration

import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.{ Actor, ActorRef, ActorSystem, AllDeadLetters, Props, SupervisorStrategy }

private final case class SpawnBatch(actors: Vector[ActorInit], reply: BlockingQueue[Vector[ActorRef]])

private final class Guardian(worker: ActorInit => Worker) extends Actor:
  override val supervisorStrategy: SupervisorStrategy = SupervisorStrategy.stoppingStrategy

  override def receive: Receive = { case SpawnBatch(actors, reply) =>
    reply.put(actors.map(init => context.actorOf(Props(worker(init)))))
  }

private final class DeadLetterCounter(undelivered: AtomicLong) extends Actor:
  override def receive: Receive = { case _: AllDeadLetters => undelivered.incrementAndGet() }

/** Apache Pekko's classic actors on one dispatcher thread, as `fraktor_classic_std` runs. */
final class ClassicBackend(timeout: FiniteDuration, worker: ActorInit => Worker = Worker(_)) extends Backend:
  override val name: String = "pekko_classic_jvm"

  private val undelivered = AtomicLong()
  private val system = ActorSystem("CompareClassic", ClassicBackend.config)
  private val guardian = system.actorOf(Props(Guardian(worker)))
  system.eventStream.subscribe(system.actorOf(Props(DeadLetterCounter(undelivered))), classOf[AllDeadLetters])

  override def spawnBatch(actors: Vector[ActorInit]): Vector[ActorRef] =
    val reply = replies[Vector[ActorRef]]()
    guardian.tell(SpawnBatch(actors, reply), ActorRef.noSender)
    awaitReply(reply, "spawn", timeout)

  override def shutdown(): Long =
    Await.result(system.terminate(), timeout)
    undelivered.get()

private object ClassicBackend:
  private val config = ConfigFactory
    .parseString("""
      pekko.loglevel = OFF
      pekko.stdout-loglevel = OFF
      pekko.log-dead-letters = off
      pekko.actor.default-dispatcher {
        executor = fork-join-executor
        fork-join-executor { parallelism-min = 1, parallelism-max = 1 }
        throughput = 5
      }
    """)
    .withFallback(ConfigFactory.load())
