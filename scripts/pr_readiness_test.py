#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Drive the readiness writer against paginated GitHub responses."""

import copy
import io
import json
import re
import unittest
from pathlib import Path

import yaml

import pr_readiness as gate

HEAD = "f87c121561b87492132030851cdc66a0dff34c8c"
BASE = "1b3c86ef99d6c163d0fe80b3c625cba4ee09bd93"
OTHER = "1e29e86d601746a416e87c21e0336200a44e19be"
ROOT = Path(__file__).resolve().parents[1]


def pull(merge="MERGEABLE", resolved=(), head=HEAD, number=685):
    return {
        "number": number, "state": "OPEN", "baseRefName": "main",
        "headRefOid": head, "baseRefOid": "65d53942090d4f43eacc1b732e9af964989b0d31",
        "baseRef": {"target": {"oid": BASE}}, "mergeable": merge,
        "reviewThreads": {
            "totalCount": len(resolved), "pageInfo": {"hasNextPage": False, "endCursor": None},
            "nodes": [{"id": str(i), "isResolved": value} for i, value in enumerate(resolved)],
        },
        "commits": {"nodes": [{"commit": {"oid": head, "status": None}}]},
    }


class GitHub:
    def __init__(self):
        self.pulls = {685: pull()}
        self.main = BASE
        self.statuses = {}
        self.writes = []
        self.reads = 0
        self.before_read = None
        self.edit_page = None
        self.summary = io.StringIO()
        self.rejected = set()

    def __call__(self, *args):
        if "--paginate" in args:
            self.reads += 1
            if self.before_read:
                self.before_read(self)
            return [[{"number": n, "head": {"sha": p["headRefOid"]}}] for n, p in self.pulls.items()]
        if "graphql" in args:
            return self.graphql(args)
        head = next(a for a in args if a.startswith("repos/o/r/statuses/")).split("/")[-1]
        if head in self.rejected:
            raise ValueError("Write rejected")
        fields = dict(a.split("=", 1) for a in args if "=" in a)
        self.writes.append((head, fields["state"], fields["description"]))
        fields["state"] = fields["state"].upper()
        self.statuses[head, fields["context"]] = fields
        return fields

    def graphql(self, args):
        query = next(a for a in args if a.startswith("query="))
        assert "statusCheckRollup" not in query
        cursor = next((a.split("=", 1)[1] for a in args if a.startswith("cursor=")), "0")
        start = int(cursor)
        repo = {"main": {"target": {"oid": self.main}}}
        response = {"data": {"repository": repo}}
        for key in re.findall(r"p(\d+):pullRequest", query):
            pr = copy.deepcopy(self.pulls[int(key)])
            repo["p" + key] = pr
            threads = pr["reviewThreads"]
            threads["nodes"] = threads["nodes"][start:start + 100]
            more = start + 100 < threads["totalCount"]
            threads["pageInfo"] = {"hasNextPage": more, "endCursor": str(start + 100) if more else None}
            contexts = [s for (sha, _), s in self.statuses.items() if sha == pr["headRefOid"]]
            pr["commits"]["nodes"][0]["commit"]["status"] = {"contexts": contexts}
            if self.edit_page:
                self.edit_page(start, pr, response)
        return response

    def sweep(self):
        self.summary = io.StringIO()
        gate.reconcile("o/r", self, self.summary)
        return self.writes[-1][1]


class PagedGitHub(GitHub):
    def __init__(self):
        super().__init__()
        self.pulls = {n: pull(number=n, head=f"{n:040x}") for n in range(1, 103)}
        self.listing = list(self.pulls)
        self.between_pages = None

    def __call__(self, *args):
        if "--paginate" not in args:
            return super().__call__(*args)
        self.reads += 1

        def rows():
            return [{"number": n, "head": {"sha": self.pulls[n]["headRefOid"]}} for n in self.listing]

        first = rows()[:100]
        if self.between_pages:
            self.between_pages(self)
        return [first, rows()[100:]]


class ListingTest(unittest.TestCase):
    def test_page_one_closure_cannot_hide_a_blocker_behind_unchanged_successes(self):
        for merge, resolved in [("CONFLICTING", []), ("MERGEABLE", [False])]:
            with self.subTest(merge=merge):
                api = PagedGitHub()
                api.sweep()
                api.writes.clear()
                api.reads = 0
                head = api.pulls[101]["headRefOid"]
                api.pulls[101] = pull(merge, resolved, head, 101)

                def close(server):
                    if server.reads == 1:
                        # Page two starts at 102. GraphQL can still echo the old open state of 1.
                        server.listing.remove(1)

                api.between_pages = close
                gate.reconcile("o/r", api, api.summary)
                self.assertEqual(api.statuses[head, "PR readiness"]["state"], "FAILURE")
                self.assertEqual([(sha, state) for sha, state, _ in api.writes], [(head, "failure")])

    def test_incomplete_pre_write_scan_never_clears_a_shared_sha(self):
        api = PagedGitHub()
        api.pulls[100] = pull(number=100)
        api.pulls[101] = pull(resolved=[False], number=101)
        api.sweep()
        api.writes.clear()
        api.reads = 0
        del api.statuses[api.pulls[2]["headRefOid"], "PR readiness"]

        def shift(server):
            server.listing.remove(1)
            server.between_pages = None

        def schedule_shift(start, pr, response):
            if pr["number"] == 102 and 1 in api.listing:
                api.between_pages = shift

        api.edit_page = schedule_shift
        gate.reconcile("o/r", api, api.summary)
        self.assertEqual(api.statuses[HEAD, "PR readiness"]["state"], "FAILURE")
        self.assertFalse(any(sha == HEAD and state == "success" for sha, state, _ in api.writes))

    def test_equal_count_replacement_and_head_move_require_a_matching_map(self):
        for replace in (True, False):
            with self.subTest(replace=replace):
                api = PagedGitHub()
                api.pulls[103] = pull("CONFLICTING", head=HEAD, number=103)

                def swap(server):
                    if server.reads == 1:
                        if replace:
                            server.listing[0] = 103
                        else:
                            server.pulls[1] = pull("CONFLICTING", head=HEAD, number=1)

                api.between_pages = swap
                groups = gate.collect("o/r", api)
                self.assertIn(HEAD, groups.keys())
                self.assertNotIn(f"{1:040x}", groups)
                self.assertEqual(api.reads, 3)

    def test_short_page_is_read_once_and_a_full_page_is_confirmed(self):
        for size, expected in [(0, 1), (99, 1), (100, 2), (101, 2)]:
            with self.subTest(size=size):
                api = PagedGitHub()
                api.listing = api.listing[:size]

                def listing(*args):
                    result = api(*args)
                    if "--paginate" in args and not result[-1]:
                        return result[:1]
                    return result

                self.assertEqual(len(gate.collect("o/r", listing)), size)
                self.assertEqual(api.reads, expected)

    def test_duplicate_or_failed_confirmation_cannot_publish(self):
        for failure in ("repeat", "unavailable"):
            with self.subTest(failure=failure):
                api = PagedGitHub()

                def corrupt(server):
                    if server.reads == 2:
                        if failure == "unavailable":
                            raise ValueError("listing unavailable")
                        server.listing.insert(0, 102)

                api.between_pages = corrupt
                with self.assertRaisesRegex(ValueError, "listing"):
                    gate.reconcile("o/r", api, api.summary)
                self.assertEqual(api.writes, [])

    def test_continuous_movement_aborts_before_writes_and_next_sweep_recovers(self):
        api = PagedGitHub()

        def move(server):
            server.pulls[1] = pull(head=HEAD if server.reads % 2 else OTHER, number=1)

        api.between_pages = move
        with self.assertRaisesRegex(RuntimeError, "listing"):
            gate.reconcile("o/r", api, api.summary)
        self.assertEqual(api.reads, 3)
        self.assertEqual(api.writes, [])
        api.between_pages = None
        api.sweep()
        self.assertEqual(api.statuses[HEAD, "PR readiness"]["state"], "SUCCESS")


class ReadinessTest(unittest.TestCase):
    def setUp(self):
        self.api = GitHub()

    def test_live_685_and_614_use_current_branch_target(self):
        api = self.api
        blocked = pull("CONFLICTING", [False, False])
        for node, identity in zip(blocked["reviewThreads"]["nodes"], ["PRRT_kwDOWRz3Dc7Ewb95", "PRRT_kwDOWRz3Dc7Ewb97"]):
            node["id"] = identity
        clear = pull(number=614, head=OTHER)
        clear["baseRefOid"] = "800e0dc06cb1310834633a9c07f5944055c00934"
        api.pulls = {685: blocked, 614: clear}
        api.sweep()
        self.assertEqual(api.statuses[HEAD, "PR readiness"]["state"], "FAILURE")
        self.assertIn("#685 Merge conflict, 2 unresolved", api.statuses[HEAD, "PR readiness"]["description"])
        self.assertEqual(api.statuses[OTHER, "PR readiness"]["state"], "SUCCESS")
        new_head = "354c5e0cf14c074a068f7d9a194a801c1e509e27"
        api.pulls[685] = pull(resolved=[False, False], head=new_head)
        self.assertEqual(api.sweep(), "failure")
        self.assertIn("No conflict, 2 unresolved", api.statuses[new_head, "PR readiness"]["description"])
        self.assertNotIn("baseRefOid", gate.FIELDS)
        self.assertIn("baseRef{target{oid}}", gate.FIELDS)

    def test_main_only_conflict_and_recovery(self):
        api = self.api
        for char, merge, expected in [("a", "MERGEABLE", "success"), ("b", "CONFLICTING", "failure"),
                                      ("c", "MERGEABLE", "success")]:
            api.main = char * 40
            api.pulls[685] = pull(merge)
            api.pulls[685]["baseRef"]["target"]["oid"] = api.main
            self.assertEqual(api.sweep(), expected)
        api.main = BASE
        self.assertEqual(api.sweep(), "error")

    def test_thread_101_resolve_reopen_and_missed_event_repair(self):
        api = self.api
        for tail, state in [([], "success"), ([False], "failure"), ([True], "success"), ([False], "failure")]:
            api.pulls[685] = pull(resolved=[True] * 100 + tail)
            self.assertEqual(api.sweep(), state)
            if state == "failure":
                self.assertIn("1 unresolved", api.writes[-1][2])
        api.sweep()
        self.assertEqual(len(api.writes), 4)
        api.statuses.clear()
        self.assertEqual(api.sweep(), "failure")
        self.assertEqual(len(api.writes), 5)
        api.pulls[685] = pull(resolved=[True] * 220)
        self.assertEqual(api.sweep(), "success")

    def test_reopening_first_thread_before_resolving_last_replaces_existing_success(self):
        api = self.api
        api.pulls[685] = pull(resolved=[True] * 101)
        self.assertEqual(api.sweep(), "success")
        api.pulls[685] = pull(resolved=[True] * 100 + [False])

        def switch(start, pr, response):
            if start == 100:
                nodes = api.pulls[685]["reviewThreads"]["nodes"]
                nodes[0]["isResolved"] = False
                nodes[100]["isResolved"] = True
                pr["reviewThreads"]["nodes"][0]["isResolved"] = True

        api.edit_page = switch
        self.assertEqual(api.sweep(), "failure")
        self.assertIn("1 unresolved", api.writes[-1][2])
        api.edit_page = None
        api.pulls[685] = pull(resolved=[True] * 101)
        self.assertEqual(api.sweep(), "success")

    def test_confirmation_rejects_changed_or_unavailable_evidence_and_recovers(self):
        for fault in ("head", "base", "mergeable", "count", "identity", "resolution", "unavailable"):
            with self.subTest(fault=fault):
                api = GitHub()
                api.pulls[685] = pull(resolved=[True] * 101)
                self.assertEqual(api.sweep(), "success")
                calls = []

                def corrupt(start, pr, response):
                    calls.append(start)
                    if len(calls) % 4 != 0:
                        return
                    threads = pr["reviewThreads"]
                    if fault == "head":
                        pr["headRefOid"] = OTHER
                        pr["commits"]["nodes"][0]["commit"]["oid"] = OTHER
                    elif fault == "base":
                        response["data"]["repository"]["main"]["target"]["oid"] = OTHER
                        pr["baseRef"]["target"]["oid"] = OTHER
                    elif fault == "mergeable":
                        pr["mergeable"] = "CONFLICTING"
                    elif fault == "count":
                        threads["totalCount"] += 1
                        threads["nodes"].append({"id": "added", "isResolved": True})
                    elif fault == "identity":
                        threads["nodes"][0]["id"] = "replacement"
                    elif fault == "resolution":
                        threads["nodes"][0]["isResolved"] = False
                    else:
                        response["errors"] = [{"message": "unavailable"}]

                api.edit_page = corrupt
                self.assertEqual(api.sweep(), "error")
                self.assertEqual(calls, [0, 100, 0, 100] * 3)
                self.assertEqual(api.writes[-1][0], HEAD)
                api.edit_page = None
                self.assertEqual(api.sweep(), "success")

    def test_confirming_read_must_start_on_the_same_head_and_main(self):
        for fault in ("head", "base", "mergeability", "missing"):
            with self.subTest(fault=fault):
                api = GitHub()
                api.pulls[685] = pull(resolved=[True] * 101)
                pages = []

                def change(start, pr, response):
                    pages.append(start)
                    if len(pages) < 3:
                        return
                    if fault == "head":
                        pr["headRefOid"] = OTHER
                        pr["commits"]["nodes"][0]["commit"]["oid"] = OTHER
                    elif fault == "base":
                        response["data"]["repository"]["main"]["target"]["oid"] = OTHER
                        pr["baseRef"]["target"]["oid"] = OTHER
                    elif fault == "mergeability":
                        pr["mergeable"] = "CONFLICTING"
                    else:
                        del response["data"]["repository"]["p685"]

                api.edit_page = change
                self.assertEqual(gate.collect("o/r", api)[HEAD][685].result[0], "error")
                self.assertEqual(pages, [0, 100, 0])

    def test_only_paginated_success_candidates_require_one_extra_pass(self):
        api = self.api
        for merge, resolved, expected in [
            ("MERGEABLE", [True] * 100, [0]),
            ("CONFLICTING", [True] * 101, [0, 100]),
            ("MERGEABLE", [True] * 100 + [False], [0, 100]),
            ("MERGEABLE", [True] * 201, [0, 100, 200] * 2),
        ]:
            api.pulls[685] = pull(merge, resolved)
            calls = []
            api.edit_page = lambda start, pr, response: calls.append(start)
            gate.collect("o/r", api)
            self.assertEqual(calls, expected)

    def test_inconsistent_pages_replace_green_and_recover(self):
        api = self.api
        api.pulls[685] = pull(resolved=[True] * 101)
        for case in ("missing", "duplicate", "total", "head", "base", "cursor", "errors", "null", "commit"):
            with self.subTest(case=case):
                api.edit_page = None
                self.assertEqual(api.sweep(), "success")

                def corrupt(start, pr, response):
                    threads = pr["reviewThreads"]
                    if not start:
                        if case == "cursor":
                            threads["pageInfo"]["endCursor"] = None
                        return
                    if case == "missing":
                        threads["nodes"].clear()
                    elif case == "duplicate":
                        threads["nodes"][0]["id"] = "0"
                    elif case == "total":
                        threads["totalCount"] = 102
                    elif case == "head":
                        pr["headRefOid"] = OTHER
                        pr["commits"]["nodes"][0]["commit"]["oid"] = OTHER
                    elif case == "base":
                        pr["baseRef"]["target"]["oid"] = "c" * 40
                        response["data"]["repository"]["main"]["target"]["oid"] = "c" * 40
                    elif case == "errors":
                        response["errors"] = [{"message": "partial"}]
                    elif case == "null":
                        threads["nodes"][0]["isResolved"] = None
                    elif case == "commit":
                        pr["commits"]["nodes"][0]["commit"]["oid"] = OTHER

                api.edit_page = corrupt
                self.assertEqual(api.sweep(), "error")
                self.assertEqual(api.writes[-1][0], HEAD)

    def test_shared_sha_both_orders_resolve_close_and_move(self):
        for order in [(685, 686), (686, 685)]:
            for transition in ("resolve", "close", "move"):
                api = GitHub()
                api.pulls = {n: pull(number=n, resolved=[n != 685]) for n in order}
                self.assertEqual(api.sweep(), "failure")
                self.assertIn("#685", api.summary.getvalue())
                self.assertIn("#686", api.summary.getvalue())
                self.assertEqual(list(api.statuses), [(HEAD, "PR readiness")])
                api.pulls = dict(reversed(api.pulls.items()))
                if transition == "close":
                    del api.pulls[685]
                elif transition == "move":
                    api.pulls[685] = pull(head=OTHER, resolved=[False])
                else:
                    api.pulls[685] = pull()
                api.sweep()
                self.assertEqual(api.statuses[HEAD, "PR readiness"]["state"], "SUCCESS")
                if transition == "move":
                    self.assertEqual(api.statuses[OTHER, "PR readiness"]["state"], "FAILURE")

    def test_rest_head_wins_against_stale_graphql_then_recovers(self):
        api = self.api
        api.pulls[685] = pull(head=OTHER)

        def stale(start, pr, response):
            pr.update(pull())

        api.edit_page = stale
        self.assertEqual(api.sweep(), "error")
        self.assertEqual([w[0] for w in api.writes], [OTHER])
        api.edit_page = None
        self.assertEqual(api.sweep(), "success")
        self.assertEqual(api.writes[-1][0], OTHER)

    def test_race_before_or_after_write_in_both_directions(self):
        for blocked in (pull("CONFLICTING"), pull(resolved=[False]), pull("CONFLICTING", head=OTHER)):
            for before, after, expected in [(pull(), blocked, "failure"), (blocked, pull(), "success")]:
                for step in (2, 3):
                    api = GitHub()
                    api.pulls[685] = before

                    def change(server):
                        if server.reads == step:
                            server.pulls[685] = after

                    api.before_read = change
                    self.assertEqual(api.sweep(), expected)
                    self.assertEqual(api.writes[-1][0], after["headRefOid"])
                    if step == 2:
                        self.assertEqual(len(api.writes), 1)

    def test_lagging_status_echo_cannot_hide_a_reversal(self):
        for initial, opposite in [(pull(), pull("CONFLICTING")), (pull("CONFLICTING"), pull())]:
            api = GitHub()
            api.pulls[685] = initial
            expected = api.sweep()
            old = copy.deepcopy(api.statuses)
            api.pulls[685] = opposite
            api.reads = 0

            def change(server):
                if server.reads == 3:
                    server.pulls[685] = initial

            def lagging(start, pr, response):
                if api.reads == 3:
                    pr["commits"]["nodes"][0]["commit"]["status"] = {"contexts": list(old.values())}

            api.before_read = change
            api.edit_page = lagging
            self.assertEqual(api.sweep(), expected)

    def test_incomplete_evidence_and_unstable_views(self):
        api = self.api
        api.pulls[685] = pull("CONFLICTING", [None])
        self.assertEqual(api.sweep(), "error")
        self.assertIn("Merge conflict", api.writes[-1][2])
        api.pulls[685] = pull("UNKNOWN", [False, False])
        self.assertEqual(api.sweep(), "error")
        self.assertIn("2 unresolved", api.writes[-1][2])

        def alternate(server):
            server.pulls[685] = pull(resolved=[server.reads % 2 == 0])

        api.before_read = alternate
        self.assertEqual(api.sweep(), "error")

    def test_write_failure_does_not_starve_other_heads(self):
        api = self.api
        api.pulls[614] = pull(head=OTHER, number=614)
        api.rejected.add(HEAD)
        with self.assertRaises(RuntimeError):
            api.sweep()
        self.assertEqual(api.statuses[OTHER, "PR readiness"]["state"], "SUCCESS")

    def test_one_new_context_alongside_one_hundred_existing_checks(self):
        api = self.api
        for i in range(100):
            api.statuses[HEAD, str(i)] = {"context": str(i), "state": "SUCCESS", "description": ""}
        existing = copy.deepcopy(api.statuses)
        api.sweep()
        api.pulls[685] = pull("CONFLICTING")
        api.sweep()
        self.assertEqual(len(api.statuses), 101)
        for key, status in existing.items():
            self.assertEqual(api.statuses[key], status)


    def test_membership_changes_between_collection_and_publish(self):
        for blocker in (685, 686):
            for transition in ("close", "move"):
                api = GitHub()
                api.pulls = {n: pull(number=n, resolved=[n != blocker]) for n in (685, 686)}

                def change(server):
                    if server.reads == 2:
                        if transition == "close":
                            del server.pulls[blocker]
                        else:
                            server.pulls[blocker] = pull(number=blocker, head=OTHER, resolved=[False])

                api.before_read = change
                api.sweep()
                self.assertEqual([state for sha, state, _ in api.writes if sha == HEAD], ["success"])
                if transition == "move":
                    self.assertEqual(api.statuses[OTHER, "PR readiness"]["state"], "FAILURE")

    def test_repeated_cursor_and_changed_count_never_pass(self):
        api = self.api
        api.pulls[685] = pull(resolved=[True] * 201)

        def repeat(start, pr, response):
            if start == 100:
                pr["reviewThreads"]["pageInfo"]["endCursor"] = "100"

        api.edit_page = repeat
        self.assertEqual(api.sweep(), "error")
        api.edit_page = None
        self.assertEqual(api.sweep(), "success")

    def test_workflows_isolate_the_writer_and_keep_the_queue_independent(self):
        workflows = ROOT / ".github/workflows"
        writer = yaml.safe_load((workflows / "pr-readiness.yml").read_text())
        signal = yaml.safe_load((workflows / "pr-review-signal.yml").read_text())
        self.assertEqual(signal["permissions"], {})
        self.assertEqual(set(signal[True]), {"pull_request_review", "pull_request_review_comment"})
        self.assertEqual(set(writer[True]), {"push", "schedule", "pull_request_target", "workflow_run"})
        self.assertEqual(writer[True]["push"]["branches"], ["main"])
        self.assertEqual(writer[True]["workflow_run"]["workflows"], [signal["name"]])
        self.assertIn("closed", writer[True]["pull_request_target"]["types"])
        self.assertIn("synchronize", writer[True]["pull_request_target"]["types"])
        self.assertEqual(writer["concurrency"], {"group": "pr-readiness", "cancel-in-progress": False})
        self.assertEqual(writer["permissions"], {"contents": "read", "pull-requests": "read", "statuses": "write"})
        steps = writer["jobs"]["reconcile"]["steps"]
        self.assertNotIn("checkout", json.dumps(steps))
        self.assertIn("ref=refs/heads/main", steps[0]["run"])
        self.assertNotIn("github.event", steps[0]["run"])


if __name__ == "__main__":
    unittest.main()
