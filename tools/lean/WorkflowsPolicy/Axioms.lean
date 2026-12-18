-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy

#print axioms workflows_domain.accepted
#print axioms workflows_domain.cache_main_push
#print axioms workflows_domain.external_pinned
#print axioms workflows_domain.cancelled_rejected
#print axioms workflows_domain.workflow_selection
#print axioms workflows_domain.unreadable_diff_runs
#print axioms workflows_domain.pr_agent.probe_is_advisory
#print axioms workflows_domain.pr_agent.advisory_outage_never_fails_main
#print axioms workflows_domain.pr_agent.config_fault_fails_closed
#print axioms workflows_domain.pr_agent.only_integrity_faults_fail
#print axioms workflows_domain.pr_agent.hard_fail_is_integrity
#print axioms workflows_domain.pr_agent.max_attempts_val
#print axioms workflows_domain.pr_agent.after_attempt_cases
#print axioms workflows_domain.pr_agent.retries_bounded
