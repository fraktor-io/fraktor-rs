import HeavyQueueGuard
import PipePoll.Proofs

#print axioms PipePoll.Proofs.on_wake_refines
#print axioms PipePoll.Proofs.on_poll_start_refines
#print axioms PipePoll.Proofs.on_poll_end_refines
#print axioms PipePoll.Proofs.only_idle_schedules_on_wake
#print axioms PipePoll.Proofs.only_scheduled_run_polls
#print axioms PipePoll.Proofs.wake_during_poll_is_kept
#print axioms PipePoll.Proofs.done_stays_done
#print axioms PipePoll.Proofs.on_run_dropped_refines
#print axioms PipePoll.Proofs.a_dropped_run_releases
#print axioms PipePoll.Proofs.on_system_stop_refines
#print axioms PipePoll.Proofs.a_system_stop_releases
#print axioms PipePoll.Proofs.on_pending_poll_end_refines
#print axioms PipePoll.Proofs.a_run_releases_only_when_stopped_during_its_poll
#print axioms PipePoll.Proofs.spec_satisfies_poller_properties
