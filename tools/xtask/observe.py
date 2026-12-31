# SPDX-License-Identifier: Apache-2.0
"""Play `release_path_boundary.qnt` on lib-release.yml, crates-io.py and release-gate.py, offline.

Each line of the input is a step of the model, and each line of the output is what the run then shows.
The job conditions, the step scripts, the gate, the seal, the publish loop and its tokens are the real
ones. Only GitHub, crates.io, Cargo and the time are replaced. A fault breaks one of them.
"""

import contextlib
import json
import os
import queue
import re
import sys
import tempfile
import threading
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / ".github/tests"), str(ROOT / ".github")]

from crates_io_token import revoke_with_retries
from release_switch_support import (
    REVOKE_STEP,
    UPLOAD_STEP,
    evaluate,
    field,
    job_runs,
    package_outputs,
    release_calls,
    run_script,
    step_runs_after,
    step_script,
    truthy,
)
from release_test_support import (
    TrustedPublishingStub,
    load_crates_io,
    load_gate,
    pull,
    workspace_cargo_toml,
    workspace_metadata,
)

SHA = "b" * 40
GRAPH = {"left": (), "right": (), "dependent": ("left", "right")}
RESULTS = {"Succeeded": "success", "Failed": "failure", "Skipped": "skipped"}
GATE_STEP = "Verify release tag and squash-merged PR via release-gate.py"
SEAL_STEP = "Package .crate archives and seal pre-build SHA-256 manifest"
VERIFY_STEP = "Verify sealed SHA-256 manifest and .crate archives before publishing"
CONFIRM_STEP = "Confirm every published crate in crates.io sparse index"
CRATES_IO_IF = " && needs.package.outputs.publish-crates-io == 'true' }}"
# The texts of lib-release.yml that a fault replaces.
BROKEN = {
    "publishes_without_switch": ((CRATES_IO_IF, " }}"), (' || [ "${PUBLISH_CRATES_IO:-false}" != "true" ]', "")),
    "releases_before_confirm": ((" && needs.confirm.result == 'success'", ""),),
    "always_waits_for_confirm": (("needs.confirm.result == 'skipped'", "needs.confirm.result == 'success'"),),
    "ignores_tag_switch": (('[ "${PUSH_RELEASE_TAG:-false}" = "true" ] && ', ""),),
    "releases_zero_as_full": (("create_args+=(--prerelease)", ":"),),
    "leaves_token": (("        if: ${{ always() }}\n", ""),),
}
# The faults that give a script another input instead.
OTHER_FAULTS = {
    "",
    "accepts_another_version",
    "accepts_changed_archive",
    "ignores_dependencies",
    "republishes",
    "keeps_old_token",
    "forgets_replaced_token",
    "gets_second_token",
    "gives_up_at_first_refusal",
}


def revoke_without_looking(*arguments):
    revoke_with_retries(*arguments)
    return True


# The faults of crates_io_token.py: the name to replace, and what stands there instead.
TOKEN_FAULTS = {
    "keeps_old_token": ("crates_io_token.REPLACE_AFTER", float("inf")),
    "forgets_replaced_token": ("crates_io_token.revoke_tokens", lambda *_: True),
    "gets_second_token": ("crates_io_token.revoke_with_retries", revoke_without_looking),
    "gives_up_at_first_refusal": ("crates_io_token.ATTEMPTS", 1),
}


def broken_tokens(fault):
    return patch(*TOKEN_FAULTS[fault]) if fault in TOKEN_FAULTS else contextlib.nullcontext()


def broken_workflow(fault):
    text = (ROOT / ".github/workflows/lib-release.yml").read_text(encoding="utf-8")
    if fault not in BROKEN and fault not in OTHER_FAULTS:
        raise ValueError(f"unknown fault {fault!r}")
    for old, new in BROKEN.get(fault, ()):
        if old not in text:
            raise ValueError(f"lib-release.yml has no {old!r}")
        text = text.replace(old, new)
    return text


def job_texts(workflow):
    parts = re.split(r"^  ([a-z-]+):\n", workflow[workflow.index("\njobs:\n") :], flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def graph_metadata(version, fault):
    packages = []
    for name, needs in GRAPH.items():
        needs = () if fault == "ignores_dependencies" else needs
        packages.append(
            {
                "id": name,
                "name": name,
                "version": version,
                "manifest_path": f"/w/crates/{name}/Cargo.toml",
                "targets": [{"kind": ["lib"]}],
                "dependencies": [{"name": need, "kind": None} for need in needs],
            }
        )
    return {"workspace_root": "/w", "workspace_members": list(GRAPH), "packages": packages}


class PublishLoop:
    """The real publish loop on a thread of its own, which stops before each upload and confirmation."""

    def __init__(self, crates, run):
        self.run, self.waiting, self.orders = run, queue.Queue(), queue.Queue()
        self.thread = threading.Thread(target=self._publish, args=(crates,), daemon=True)
        self.thread.start()
        self.next = self.waiting.get(timeout=60)

    def _publish(self, crates):
        run = self.run
        try:
            with (
                patch.object(crates, "precheck_crate", self._precheck),
                patch.object(crates, "cargo_publish", self._upload),
                patch.object(crates, "confirm_crate", self._confirm),
                broken_tokens(run.fault),
            ):
                crates.publish_loop(run.manifest, SHA, "origin", 1, crates.Deadline(60), run.runtime())
            self.waiting.put("Succeeded")
        except (InterruptedError, crates.Stop) as err:
            print(repr(err), file=sys.stderr)
            self.waiting.put("Failed")

    def _wait(self):
        self.waiting.put("Running")
        if self.orders.get() == "crash":
            raise InterruptedError

    def _precheck(self, crate, *_args, **_kwargs):
        forgets = self.run.fault == "republishes" and crate == "left"
        return "published" if crate in self.run.view["uploaded"] and not forgets else "pending"

    def _upload(self, crate, *_args, token):
        self._wait()
        seen = self.run.view
        if not self.run.service.accepts(token()):
            seen["refused"].append(crate)
            raise self.run.crates.Stop(f"crates.io refused the token for {crate}")
        seen["repeated" if crate in seen["uploaded"] else "uploaded"].append(crate)

    def _confirm(self, crate, *_args, **_kwargs):
        if crate not in self.run.view["confirmed"]:
            self._wait()
            self.run.view["confirmed"].append(crate)

    def order(self, order):
        self.orders.put(order)
        self.next = self.waiting.get(timeout=60)


class Release:
    """One release tag and the runs of lib-release.yml for it."""

    def __init__(self, fault, work, setup):
        self.fault, self.setup = fault, setup
        self.bundle = Path(work) / "release-bundle"
        self.workflow = broken_workflow(fault)
        self.jobs = job_texts(self.workflow)
        self.crates, self.manifest, self.outputs, self.loop = load_crates_io(), None, {}, None
        self.switches = {
            "PUSH_RELEASE_TAG": json.dumps(setup["pushTag"]),
            "PUBLISH_CRATES_IO": json.dumps(setup["cratesIo"]),
        }
        self.previous, self.version = ("0.0.9", "0.1.0") if setup["beforeOne"] else ("0.9.0", "1.0.0")
        self.tag = f"v{self.version}" if setup["matches"] else f"v{self.version[:-1]}1"
        # The tokens before `first_token` are of an earlier publish job.
        self.service, self.token_file, self.first_token = TrustedPublishingStub(), None, 0
        waiting = dict.fromkeys(("package", "publish", "confirm"), "Waiting")
        self.view = {"sealed": False, **self.tokens(), "cleanup": "NoCleanup", **waiting, "release": "Undecided"}
        self.view |= {"uploaded": [], "confirmed": [], "repeated": [], "refused": []}

    def tokens(self):
        """The newest token of the publish job, the tokens that crates.io still accepts, and the refused revocations."""
        service, state = self.service, "NoToken"
        accepted = list(map(service.accepts, service.tokens))
        for token, since in list(service.tokens.items())[self.first_token :]:
            halves = int(2 * (service.now - since) / service.LIFETIME)
            state = "Revoked" if token in service.revoked else ("Fresh", "Due", "Expired")[min(halves, 2)]
        own, leftover = sum(accepted[self.first_token :]), sum(accepted[: self.first_token])
        return {"token": state, "accepted": own, "leftover": leftover, "denied": service.denied}

    def runtime(self):
        return self.crates.Runtime(
            git=lambda *_: "", clock=lambda: self.service.now, sleep=lambda _: None, token_file=self.token_file
        )

    def needs(self, job):
        return set(re.findall(r"[a-z-]+", field(self.jobs[job], "needs", 4) or ""))

    def starts(self, job):
        """Whether the condition of the job holds after the jobs that it needs."""
        needs = self.needs(job)
        ancestors = needs.union(*(self.needs(need) for need in needs))
        results = {name: RESULTS[self.view[name]] for name in ancestors}
        return job_runs(self.jobs[job], needs, ancestors, results, self.outputs, False)

    def step_runs(self, name):
        step = self.workflow[self.workflow.index(f"      - name: {name}\n") + 1 :]
        return truthy(evaluate(field(step, "if", 8), {"steps": {"resolve": {"outputs": self.outputs}}}))

    def script(self, name, stubs, **env):
        # `jq` can be a shim that reads its settings from the home directory.
        env |= {"HOME": os.environ["HOME"], "RUNNER_TEMP": str(self.bundle.parent), **self.switches}
        env |= {"TAG": self.tag, "RELEASE_SHA": SHA}
        code, errors, calls = run_script(step_script(self.workflow, name), env, stubs)
        print(errors, file=sys.stderr)
        return code == 0, calls

    def package(self):
        self.outputs = package_outputs(self.workflow, self.switches, self.tag)
        gate = load_gate()
        try:
            if self.step_runs(GATE_STEP):
                self.check_tag(gate)
            if self.step_runs(SEAL_STEP):
                self.seal()
                self.view["sealed"] = True
        except (gate.GateError, self.crates.Stop) as err:
            print(err, file=sys.stderr)
            self.view["package"] = "Failed"
        else:
            self.view["package"] = "Succeeded"

    def check_tag(self, gate):
        asked = f"v{self.version}" if self.fault == "accepts_another_version" else self.tag
        before, after = workspace_cargo_toml(self.previous), workspace_cargo_toml(self.version)
        pulls = (pull(SHA, self.version, self.previous),)
        tags, metadata = {f"v{self.version}": SHA}, workspace_metadata(self.version)
        candidate = gate.Candidate(
            "fraktor-io/fraktor-rs", SHA, before, after, ("Cargo.toml",), pulls, tags, True, metadata=metadata
        )
        gate.check_candidate("release", candidate, asked)

    def seal(self):
        archives, lock = self.bundle / "crates", self.bundle / "Cargo.lock"
        archives.mkdir(parents=True)
        lock.write_text("lock", encoding="utf-8")
        for crate in GRAPH:
            (archives / f"{crate}-{self.version}.crate").write_text(crate, encoding="utf-8")
        changed = archives / f"right-{self.version}.crate"
        if self.setup["tampered"] and self.fault == "accepts_changed_archive":
            changed.write_text("changed", encoding="utf-8")
        output, metadata = self.bundle / "release-manifest.json", graph_metadata(self.version, self.fault)
        self.manifest = self.crates.record_manifest(self.version, lock, archives, output, metadata)
        if self.setup["tampered"]:
            changed.write_text("changed", encoding="utf-8")
        self.crates.verify_crates(self.manifest, archives)

    def start_publish(self):
        self.view |= {"confirm": "Waiting", "release": "Undecided", "cleanup": "NoCleanup"}
        self.first_token, self.service.denied = len(self.service.tokens), 0
        if not self.starts("publish"):
            self.view["publish"] = "Skipped"
            return
        stubs = {"git": f"echo {SHA}", "python3": ""}
        self.view["publish"] = "Failed"
        if not self.script(VERIFY_STEP, stubs)[0]:
            return
        passed, calls = self.script(UPLOAD_STEP, stubs)
        if passed and "publish-loop" in calls:
            self.view["publish"] = "Running"
            self.token_file = Path(calls[calls.index("--token-file") + 1])
            # Each job gets a new runner, without the files of an earlier one.
            self.token_file.unlink(missing_ok=True)
            self.loop = PublishLoop(self.crates, self)

    def end_publish(self):
        self.view["publish"] = self.loop.next
        if step_runs_after(self.workflow, REVOKE_STEP, RESULTS[self.loop.next]):
            _passed, calls = self.script(REVOKE_STEP, {"python3": ""})
            with broken_tokens(self.fault):
                if self.crates.main(calls[calls.index(".github/crates-io.py") :], self.runtime()):
                    self.view["publish"] = "Failed"
            self.view["cleanup"] = "Unconfirmed" if self.token_file.exists() else "Cleaned"

    def run_confirm(self):
        if not self.starts("confirm"):
            self.view["confirm"] = "Skipped"
            return
        # `crates-io.py confirm --crate <crate>` answers from the index of the model.
        stub = 'case " $INDEX " in *" $4 "*) ;; *) exit 1 ;; esac'
        passed, calls = self.script(CONFIRM_STEP, {"python3": stub}, INDEX=" ".join(self.view["confirmed"]))
        asked = {calls[at + 1] for at, call in enumerate(calls) if call == "--crate"}
        self.view["confirm"] = "Succeeded" if passed and asked == set(GRAPH) else "Failed"

    def create_release(self):
        if not self.starts("github-release"):
            self.view["release"] = "Refused"
            return
        calls = release_calls(self.workflow, self.switches, self.tag)
        if "create" in calls:
            self.view["release"] = "Prerelease" if "--prerelease" in calls else "FullRelease"

    def go_on(self):
        self.loop.order("go")
        if self.loop.next == "Failed":
            self.end_publish()

    def crash(self):
        self.loop.order("crash")
        self.end_publish()

    def pass_time(self):
        self.service.now += self.service.LIFETIME / 2

    def refuse_revocations(self, count):
        # Quint writes a number as `{"#bigint": "4"}`.
        self.service.failures = [("DELETE", 500)] * int(count["#bigint"] if isinstance(count, dict) else count)

    def play(self, action, **arguments):
        actions = {
            "Package": self.package,
            "StartPublish": self.start_publish,
            "UploadCrate": self.go_on,
            "ConfirmCrate": self.go_on,
            "PassTime": self.pass_time,
            "RefuseRevocations": self.refuse_revocations,
            "CrashPublish": self.crash,
            "FinishPublish": self.end_publish,
            "RunConfirm": self.run_confirm,
            "CreateRelease": self.create_release,
        }
        actions[action](**arguments)
        self.view |= self.tokens()


def main():
    release, answers = None, sys.stdout
    os.environ |= {**TrustedPublishingStub.ENV, "GITHUB_SHA": SHA}
    # The scripts under test print as well.
    with tempfile.TemporaryDirectory() as work, contextlib.redirect_stdout(sys.stderr):
        for number, line in enumerate(sys.stdin):
            step = json.loads(line)
            if step["action"] == "Init":
                release = Release(sys.argv[1], Path(work) / str(number), step["setup"])
                requests = patch("crates_io_token.http", release.service.http)
                requests.start()
            else:
                release.play(**step)
            print(json.dumps(release.view), file=answers, flush=True)


if __name__ == "__main__":
    main()
