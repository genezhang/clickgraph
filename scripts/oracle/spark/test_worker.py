"""Unit tests for worker.py error capture (no Spark needed).

worker.py starts a SparkSession at import time, so the error helpers are
extracted by AST and exec'd in isolation; the rest of the module is never
executed here.
"""
import ast
from pathlib import Path

WORKER = Path(__file__).with_name("worker.py")
HELPERS = {"full_error_text", "_error_message", "_error_label", "_next_cause",
           "_is_java_member", "_own_java_exception"}


def _load_helpers():
    tree = ast.parse(WORKER.read_text())
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in HELPERS]
    assert nodes, "worker.py defines no error-capture helpers"
    mod = ast.Module(body=nodes, type_ignores=[])
    ns = {}
    exec(compile(mod, str(WORKER), "exec"), ns)
    assert "full_error_text" in ns, "worker.py must define full_error_text(e)"
    return ns["full_error_text"]


full_error_text = _load_helpers()


class _JavaClass:
    def __init__(self, name):
        self._name = name

    def getSimpleName(self):
        return self._name

    def getName(self):
        return f"java.lang.{self._name}"


class FakeJava:
    """Stand-in for a Py4J Java throwable: getMessage/getCause/getClass."""

    def __init__(self, message, cause=None, name="SparkException"):
        self._message = message
        self._cause = cause
        self._name = name

    def getMessage(self):
        return self._message

    def getCause(self):
        return self._cause

    def getClass(self):
        return _JavaClass(self._name)

    def __str__(self):
        return self._message


class FakePy4J(Exception):
    def __init__(self, java_exception):
        super().__init__("An error occurred while calling collectToPython")
        self.java_exception = java_exception


def test_walks_java_exception_and_getcause_chain_recursively():
    deep = FakeJava("[INVALID_RECURSIVE_REFERENCE.PLACE] trails", name="AnalysisException")
    mid = FakeJava("cteRecursionRowLimit exceeded for vlp_p_trails", cause=deep, name="SparkException")
    top = FakeJava("job failed", cause=mid)
    text = full_error_text(FakePy4J(top))
    assert "job failed" in text
    assert "cteRecursionRowLimit" in text and "vlp_p_trails" in text
    assert "INVALID_RECURSIVE_REFERENCE" in text
    # Cause order preserved: top before deeper causes.
    assert text.index("job failed") < text.index("cteRecursionRowLimit") < text.index("INVALID_RECURSIVE_REFERENCE")


def test_caps_stored_text_at_16000_chars():
    deep = FakeJava("y" * 20000, name="DeepCause")
    text = full_error_text(FakePy4J(FakeJava("x" * 20000, cause=deep)))
    assert len(text) <= 16000


def test_self_causing_java_exception_terminates():
    node = FakeJava("loop")
    node._cause = node  # getCause() returns itself, as Throwable does when unset
    text = full_error_text(FakePy4J(node))
    assert "loop" in text
    assert text.count("loop") == 1


def test_python_cause_chain_without_java():
    try:
        try:
            raise ValueError("root cause INVALID_RECURSIVE_REFERENCE")
        except ValueError as inner:
            raise RuntimeError("wrapper") from inner
    except RuntimeError as e:
        text = full_error_text(e)
    assert "wrapper" in text
    assert "INVALID_RECURSIVE_REFERENCE" in text


class JavaMember:
    """Py4J auto-vivified placeholder for a missing attribute."""

    def __call__(self, *a):
        return self


class AutoVivifyJava(FakeJava):
    def __getattr__(self, name):
        if name == "java_exception":
            return JavaMember()
        raise AttributeError(name)


def test_py4j_autovivified_java_exception_attr_is_ignored():
    # A Py4J gateway object returns a JavaMember for `java_exception`
    # instead of raising; the walk must follow getCause(), not the member.
    deep = FakeJava("deep INVALID_RECURSIVE_REFERENCE cause", name="AnalysisException")
    top = AutoVivifyJava("top failure", cause=deep)
    text = full_error_text(FakePy4J(top))
    assert "top failure" in text
    assert "INVALID_RECURSIVE_REFERENCE" in text
    assert "JavaMember" not in text


def test_empty_message_falls_back_to_repr():
    text = full_error_text(Exception())
    assert text  # non-empty fallback (repr), never ""
