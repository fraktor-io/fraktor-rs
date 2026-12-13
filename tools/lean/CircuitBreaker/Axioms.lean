import HeavyQueueGuard
import CircuitBreaker

#print axioms CircuitBreaker.Proofs.transition_refines
#print axioms CircuitBreaker.Proofs.trips_at_refines
#print axioms CircuitBreaker.Proofs.admit_refines
#print axioms CircuitBreaker.Proofs.admit_takes_the_probe_once
#print axioms CircuitBreaker.Proofs.call_succeeded_refines
#print axioms CircuitBreaker.Proofs.call_failed_refines
#print axioms CircuitBreaker.Proofs.reset_timeout_elapsed_refines
#print axioms CircuitBreaker.Proofs.closed_below_max_call_failed
#print axioms CircuitBreaker.Proofs.closed_below_max_call_succeeded
#print axioms CircuitBreaker.Proofs.closed_below_max_reset_timeout_elapsed
#print axioms CircuitBreaker.Proofs.closed_below_max_admit
#print axioms CircuitBreaker.Proofs.advance_refines
#print axioms CircuitBreaker.Proofs.advance_bounded
#print axioms CircuitBreaker.Proofs.remaining_refines
#print axioms CircuitBreaker.Proofs.reset_returns_to_configured
