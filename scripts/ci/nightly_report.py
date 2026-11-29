#!/usr/bin/env python3
"""Keep one GitHub issue in step with the Nightly Full Suite.

Run by the `report` job of `.github/workflows/nightly.yml` after the suite:

* the suite failed and no issue labelled `nightly-failure` is open: open one;
* it failed and one is open: comment only when the set of failing tests has
  changed since the last report (a red night with the same failures is silent);
* it passed and one is open: comment and close it.

The failing set is read from pytest's JUnit file (`JUNIT_XML`). When the suite
failed before pytest ran (the build, a lint step, the data setup) there is no
file, and the failed step names from the Actions API stand in for it.

Environment: GH_TOKEN, GITHUB_REPOSITORY, GITHUB_RUN_ID, GITHUB_SERVER_URL,
GITHUB_SHA, NIGHTLY_RESULT (`success` or `failure`), JUNIT_XML (optional).
Only the `gh` CLI is used; nothing is installed.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

LABEL = "nightly-failure"
LABEL_COLOR = "d93f0b"
LABEL_DESCRIPTION = "Opened and closed by the Nightly Full Suite"
TITLE = "Nightly Full Suite is failing"
JOB_NAME = "Full cargo test + full pytest integration suite"

# The last failing set a report carried, as JSON inside an HTML comment, so
# the next night can tell "same failures" from "different failures".
MARKER = re.compile(r"<!-- nightly-failures: (\{.*?\}) -->", re.S)
MAX_STORED = 400  # ids kept in the marker
MAX_LISTED = 60  # ids spelled out in the visible text

INTRO = (
    "This issue is opened by the Nightly Full Suite when it fails and closed "
    "when it passes. It gets a comment only when the set of failing tests "
    "changes, so a night with the same failures adds nothing."
)


def failed_tests(path: str | None) -> list[str]:
    """Ids (`classname.name`) of the failed and errored test cases."""
    if not path or not os.path.exists(path):
        return []
    try:
        cases = list(ET.parse(path).iter("testcase"))
    except ET.ParseError:
        # pytest killed mid-write leaves a truncated file; the failed steps
        # still say what went wrong.
        return []
    found = set()
    for case in cases:
        if case.find("failure") is not None or case.find("error") is not None:
            found.add(f"{case.get('classname', '')}.{case.get('name', '')}".strip("."))
    return sorted(found)


def failed_steps(gh, repo: str, run_id: str) -> list[str]:
    """Names of the steps that failed in the suite's job (Actions API)."""
    try:
        out = gh("api", f"repos/{repo}/actions/runs/{run_id}/jobs", "--paginate")
        jobs = []
        # --paginate prints one JSON document per page.
        decoder = json.JSONDecoder()
        text, i = out.strip(), 0
        while i < len(text):
            page, i = decoder.raw_decode(text, i)
            jobs += page.get("jobs", [])
            while i < len(text) and text[i].isspace():
                i += 1
    except (subprocess.CalledProcessError, ValueError):
        return []
    return [
        step["name"]
        for job in jobs
        if job.get("name") == JOB_NAME
        for step in job.get("steps", [])
        if step.get("conclusion") == "failure"
    ]


def signature(items: list[str]) -> str:
    return hashlib.sha256("\n".join(sorted(items)).encode()).hexdigest()[:12]


def encode_marker(items: list[str]) -> str:
    stored = sorted(items)[:MAX_STORED]
    payload = json.dumps({"sig": signature(items), "ids": stored})
    # `--` must not appear inside an HTML comment; - is a JSON escape.
    return f"<!-- nightly-failures: {payload.replace('--', '-' + chr(92) + 'u002d')} -->"


def decode_marker(text: str) -> dict | None:
    found = MARKER.findall(text or "")
    if not found:
        return None
    try:
        data = json.loads(found[-1])
    except ValueError:
        return None
    if not isinstance(data, dict) or "sig" not in data or "ids" not in data:
        return None
    return data


def last_report(issue: dict) -> dict | None:
    """The marker of the newest comment that has one, else the body's."""
    for comment in reversed(issue.get("comments") or []):
        marker = decode_marker(comment.get("body", ""))
        if marker:
            return marker
    return decode_marker(issue.get("body", ""))


def bullets(ids: list[str]) -> str:
    shown = ids[:MAX_LISTED]
    text = "\n".join(f"- `{i}`" for i in shown)
    if len(ids) > len(shown):
        text += f"\n- … and {len(ids) - len(shown)} more"
    return text


def report_text(run_url, sha, items, steps, previous) -> str:
    lines = [f"**Nightly run failed:** {run_url} (`{(sha or '')[:8]}`)"]
    if steps:
        lines.append("Failed step: " + ", ".join(f"`{s}`" for s in steps))
    lines.append("")
    lines.append(f"**{len(items)} failing:**" if items else "**No failing test found.**")
    if previous is not None:
        old = set(previous["ids"])
        new = sorted(set(items) - old)
        fixed = sorted(old - set(items))
        lines.append(f"Since the last report: {len(new)} new, {len(fixed)} no longer failing.")
        if new:
            lines += ["", "New:", bullets(new)]
        if fixed:
            lines += ["", "No longer failing:", bullets(fixed)]
    if items:
        lines += [
            "",
            "<details><summary>All failing</summary>",
            "",
            bullets(sorted(items)),
            "",
            "</details>",
        ]
    lines += ["", encode_marker(items)]
    return "\n".join(lines)


def open_issue(gh, repo: str) -> dict | None:
    """The oldest open issue with the label, with its body and comments."""
    listed = json.loads(
        gh("issue", "list", "--repo", repo, "--label", LABEL, "--state", "open",
           "--json", "number", "--limit", "20")
    )
    if not listed:
        return None
    number = min(i["number"] for i in listed)
    return json.loads(
        gh("issue", "view", str(number), "--repo", repo, "--json", "number,body,comments")
    )


def ensure_label(gh, repo: str) -> None:
    try:
        gh("label", "create", LABEL, "--repo", repo, "--color", LABEL_COLOR,
           "--description", LABEL_DESCRIPTION)
    except subprocess.CalledProcessError:
        pass  # it exists already


def run(env: dict, gh) -> int:
    repo = env["GITHUB_REPOSITORY"]
    result = env.get("NIGHTLY_RESULT", "")
    run_url = f"{env.get('GITHUB_SERVER_URL', 'https://github.com')}/{repo}/actions/runs/{env.get('GITHUB_RUN_ID', '')}"

    if result not in ("success", "failure"):
        print(f"nightly result is {result!r} (cancelled or skipped): nothing to report")
        return 0

    issue = open_issue(gh, repo)

    if result == "success":
        if issue is None:
            print("nightly passed and no issue is open")
            return 0
        gh("issue", "comment", str(issue["number"]), "--repo", repo, "--body-file", "-",
           input=f"The nightly passed: {run_url}. Closing.")
        gh("issue", "close", str(issue["number"]), "--repo", repo)
        print(f"closed #{issue['number']}")
        return 0

    tests = failed_tests(env.get("JUNIT_XML"))
    steps = failed_steps(gh, repo, env.get("GITHUB_RUN_ID", ""))
    items = tests or [f"step: {s}" for s in steps]
    previous = last_report(issue) if issue else None

    if issue is not None and previous is not None and previous["sig"] == signature(items):
        print(f"#{issue['number']}: the same {len(items)} failures as the last report; no comment")
        return 0

    text = report_text(run_url, env.get("GITHUB_SHA"), items, steps, previous)
    if issue is None:
        ensure_label(gh, repo)
        url = gh("issue", "create", "--repo", repo, "--title", TITLE, "--label", LABEL,
                 "--body-file", "-", input=f"{INTRO}\n\n{text}")
        print(f"opened {url.strip()}")
    else:
        gh("issue", "comment", str(issue["number"]), "--repo", repo, "--body-file", "-", input=text)
        print(f"commented on #{issue['number']}")
    return 0


def gh_cli(*args: str, input: str | None = None) -> str:
    done = subprocess.run(["gh", *args], input=input, capture_output=True, text=True, check=False)
    if done.returncode != 0:
        sys.stderr.write(done.stderr)
        raise subprocess.CalledProcessError(done.returncode, ["gh", *args], done.stdout, done.stderr)
    return done.stdout


if __name__ == "__main__":
    sys.exit(run(dict(os.environ), gh_cli))
