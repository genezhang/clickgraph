"""Tests for scripts/ci/nightly_report.py, with a fake `gh`."""

import json
import os
import subprocess
import sys
import textwrap

sys.path.insert(0, os.path.dirname(__file__))

import nightly_report as nr  # noqa: E402

REPO = "o/r"
RUN_URL = "https://github.com/o/r/actions/runs/77"
ENV = {
    "GITHUB_REPOSITORY": REPO,
    "GITHUB_RUN_ID": "77",
    "GITHUB_SERVER_URL": "https://github.com",
    "GITHUB_SHA": "0123456789abcdef",
}

JUNIT = textwrap.dedent(
    """\
    <testsuites><testsuite>
      <testcase classname="tests.a.TestX" name="test_ok"/>
      <testcase classname="tests.a.TestX" name="test_fails"><failure message="boom"/></testcase>
      <testcase classname="tests.b" name="test_errors"><error message="setup"/></testcase>
      <testcase classname="tests.b" name="test_skipped"><skipped/></testcase>
    </testsuite></testsuites>
    """
)
FAILING = ["tests.a.TestX.test_fails", "tests.b.test_errors"]


class FakeGh:
    """Answers the read calls from `issues`/`jobs`, records every call."""

    def __init__(self, issues=None, jobs=None):
        self.issues = issues or []  # [{"number", "body", "comments"}]
        self.jobs = jobs
        self.calls = []

    def __call__(self, *args, input=None):
        self.calls.append((args, input))
        if args[:2] == ("issue", "list"):
            return json.dumps([{"number": i["number"]} for i in self.issues])
        if args[:2] == ("issue", "view"):
            return json.dumps(next(i for i in self.issues if str(i["number"]) == args[2]))
        if args[0] == "api":
            if self.jobs is None:
                raise subprocess.CalledProcessError(1, "gh")
            return "\n".join(json.dumps(page) for page in self.jobs)
        if args[:2] == ("issue", "create"):
            return "https://github.com/o/r/issues/99\n"
        return ""

    def writes(self):
        return [
            c for c in self.calls
            if c[0][:2] in (("issue", "create"), ("issue", "comment"), ("issue", "close"), ("label", "create"))
        ]


def junit_file(tmp_path, text=JUNIT):
    path = tmp_path / "report.xml"
    path.write_text(text)
    return str(path)


def report_comment(ids, previous=None):
    return {"body": nr.report_text(RUN_URL, "abc", ids, [], previous)}


def test_junit_counts_failures_and_errors_only(tmp_path):
    assert nr.failed_tests(junit_file(tmp_path)) == FAILING


def test_a_truncated_junit_file_is_no_tests_not_a_crash(tmp_path):
    cut = junit_file(tmp_path, JUNIT[: len(JUNIT) // 2])
    assert nr.failed_tests(cut) == []


def test_missing_junit_is_no_tests(tmp_path):
    assert nr.failed_tests(None) == []
    assert nr.failed_tests(str(tmp_path / "nope.xml")) == []


def test_marker_round_trips_ids_with_dashes_and_comment_closers():
    ids = ["a.test[--flag]", "b.test[x-->y]", "c.test[---]"]
    text = "intro\n" + nr.encode_marker(ids)
    inner = text.split("<!-- ", 1)[1].rsplit(" -->", 1)[0]
    assert "--" not in inner  # would end the HTML comment early
    got = nr.decode_marker(text)
    assert got["ids"] == sorted(ids) and got["sig"] == nr.signature(ids)


def test_signature_ignores_order_and_changes_with_the_set():
    assert nr.signature(["a", "b"]) == nr.signature(["b", "a"])
    assert nr.signature(["a", "b"]) != nr.signature(["a"])


def test_first_failure_opens_one_issue_with_the_label(tmp_path):
    gh = FakeGh()
    env = {**ENV, "NIGHTLY_RESULT": "failure", "JUNIT_XML": junit_file(tmp_path)}
    assert nr.run(env, gh) == 0
    kinds = [c[0][:2] for c in gh.writes()]
    assert kinds == [("label", "create"), ("issue", "create")]
    create = next(c for c in gh.writes() if c[0][:2] == ("issue", "create"))
    assert create[0][create[0].index("--label") + 1] == "nightly-failure"
    body = create[1]
    assert RUN_URL in body and "`01234567`" in body
    assert all(f"`{t}`" in body for t in FAILING)
    assert nr.decode_marker(body)["ids"] == FAILING


def test_same_failures_add_nothing(tmp_path):
    issue = {"number": 5, "body": "x", "comments": [report_comment(FAILING)]}
    gh = FakeGh(issues=[issue])
    env = {**ENV, "NIGHTLY_RESULT": "failure", "JUNIT_XML": junit_file(tmp_path)}
    nr.run(env, gh)
    assert gh.writes() == []


def test_a_changed_set_comments_with_what_is_new_and_fixed(tmp_path):
    old = ["tests.a.TestX.test_fails", "tests.old.test_gone"]
    issue = {"number": 5, "body": "x", "comments": [report_comment(old)]}
    gh = FakeGh(issues=[issue])
    env = {**ENV, "NIGHTLY_RESULT": "failure", "JUNIT_XML": junit_file(tmp_path)}
    nr.run(env, gh)
    [(args, body)] = gh.writes()
    assert args[:3] == ("issue", "comment", "5")
    assert "1 new, 1 no longer failing" in body
    assert "New:\n- `tests.b.test_errors`" in body
    assert "No longer failing:\n- `tests.old.test_gone`" in body
    assert nr.decode_marker(body)["ids"] == FAILING


def test_the_newest_comment_with_a_marker_is_the_baseline(tmp_path):
    issue = {
        "number": 5,
        "body": "x",
        "comments": [report_comment(["old.test"]), report_comment(FAILING), {"body": "a human reply"}],
    }
    gh = FakeGh(issues=[issue])
    env = {**ENV, "NIGHTLY_RESULT": "failure", "JUNIT_XML": junit_file(tmp_path)}
    nr.run(env, gh)
    assert gh.writes() == []


def test_an_issue_without_a_marker_is_adopted_with_a_full_comment(tmp_path):
    issue = {"number": 8, "body": "written by a person", "comments": []}
    gh = FakeGh(issues=[issue])
    env = {**ENV, "NIGHTLY_RESULT": "failure", "JUNIT_XML": junit_file(tmp_path)}
    nr.run(env, gh)
    [(args, body)] = gh.writes()
    assert args[:3] == ("issue", "comment", "8")
    assert "Since the last report" not in body
    assert nr.decode_marker(body)["ids"] == FAILING


def test_the_oldest_open_issue_is_the_one_used(tmp_path):
    issues = [
        {"number": 30, "body": "", "comments": []},
        {"number": 12, "body": "", "comments": []},
    ]
    gh = FakeGh(issues=issues)
    env = {**ENV, "NIGHTLY_RESULT": "failure", "JUNIT_XML": junit_file(tmp_path)}
    nr.run(env, gh)
    assert gh.writes()[0][0][:3] == ("issue", "comment", "12")


def test_failure_before_pytest_reports_the_failed_step():
    jobs = [
        {"jobs": [{"name": "other", "steps": [{"name": "x", "conclusion": "failure"}]}]},
        {"jobs": [{"name": nr.JOB_NAME, "steps": [
            {"name": "Build", "conclusion": "success"},
            {"name": "Lint", "conclusion": "failure"},
            {"name": "Run full cargo test suite", "conclusion": "skipped"},
        ]}]},
    ]
    gh = FakeGh(jobs=jobs)
    nr.run({**ENV, "NIGHTLY_RESULT": "failure"}, gh)
    [(args, body)] = [w for w in gh.writes() if w[0][:2] == ("issue", "create")]
    assert "Failed step: `Lint`" in body
    assert nr.decode_marker(body)["ids"] == ["step: Lint"]


def test_failure_with_no_junit_and_an_unreadable_api_still_reports():
    gh = FakeGh(jobs=None)
    nr.run({**ENV, "NIGHTLY_RESULT": "failure"}, gh)
    create = next(w for w in gh.writes() if w[0][:2] == ("issue", "create"))
    assert "No failing test found." in create[1]


def test_a_pass_closes_the_open_issue():
    issue = {"number": 5, "body": "x", "comments": []}
    gh = FakeGh(issues=[issue])
    nr.run({**ENV, "NIGHTLY_RESULT": "success"}, gh)
    kinds = [w[0][:3] for w in gh.writes()]
    assert kinds == [("issue", "comment", "5"), ("issue", "close", "5")]
    assert RUN_URL in gh.writes()[0][1]


def test_a_pass_with_no_issue_does_nothing():
    gh = FakeGh()
    nr.run({**ENV, "NIGHTLY_RESULT": "success"}, gh)
    assert gh.writes() == []


def test_cancelled_or_skipped_does_nothing_and_does_not_even_look():
    for result in ("cancelled", "skipped", ""):
        gh = FakeGh()
        assert nr.run({**ENV, "NIGHTLY_RESULT": result}, gh) == 0
        assert gh.calls == []


def test_a_long_list_is_capped_in_the_text_but_not_in_the_signature():
    ids = [f"tests.t.test_{n:03d}" for n in range(nr.MAX_LISTED + 25)]
    text = nr.report_text(RUN_URL, "abc", ids, [], None)
    assert "… and 25 more" in text
    assert text.count("- `tests.t.test_") == nr.MAX_LISTED
    assert nr.decode_marker(text)["sig"] == nr.signature(ids)
