"""Test suite for dagrunner. Run: python -m unittest discover -s tests -v"""

import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest

from dagrunner import DAG, DAGError, Runner, Task


def make_dag(*tasks, name="test"):
    dag = DAG(name)
    for task in tasks:
        dag.add(task)
    return dag


class TestValidation(unittest.TestCase):
    def test_cycle_detected(self):
        dag = make_dag(
            Task("a", func=lambda: 1, depends_on=["c"]),
            Task("b", func=lambda: 1, depends_on=["a"]),
            Task("c", func=lambda: 1, depends_on=["b"]),
        )
        with self.assertRaises(DAGError):
            dag.validate()

    def test_self_dependency_detected(self):
        dag = make_dag(Task("a", func=lambda: 1, depends_on=["a"]))
        with self.assertRaises(DAGError):
            dag.validate()

    def test_unknown_dependency_detected(self):
        dag = make_dag(Task("a", func=lambda: 1, depends_on=["ghost"]))
        with self.assertRaises(DAGError):
            dag.validate()

    def test_duplicate_task_rejected(self):
        dag = make_dag(Task("a", func=lambda: 1))
        with self.assertRaises(DAGError):
            dag.add(Task("a", func=lambda: 2))

    def test_task_needs_exactly_one_body(self):
        with self.assertRaises(DAGError):
            Task("a")
        with self.assertRaises(DAGError):
            Task("a", func=lambda: 1, command=["true"])

    def test_topological_order_respects_dependencies(self):
        dag = make_dag(
            Task("load", func=lambda: 1, depends_on=["clean", "enrich"]),
            Task("clean", func=lambda: 1, depends_on=["extract"]),
            Task("enrich", func=lambda: 1, depends_on=["extract"]),
            Task("extract", func=lambda: 1),
        )
        order = dag.topological_order()
        self.assertLess(order.index("extract"), order.index("clean"))
        self.assertLess(order.index("extract"), order.index("enrich"))
        self.assertLess(order.index("clean"), order.index("load"))
        self.assertLess(order.index("enrich"), order.index("load"))


class TestExecution(unittest.TestCase):
    def test_dependency_ordering_at_runtime(self):
        events = []
        lock = threading.Lock()

        def record(name):
            def fn():
                with lock:
                    events.append(name)
            return fn

        dag = make_dag(
            Task("a", func=record("a")),
            Task("b", func=record("b"), depends_on=["a"]),
            Task("c", func=record("c"), depends_on=["b"]),
        )
        report = Runner(max_workers=4).run(dag)
        self.assertTrue(report.succeeded)
        self.assertEqual(events, ["a", "b", "c"])

    def test_parallelism_speeds_up_independent_tasks(self):
        def slow():
            time.sleep(0.3)

        dag = make_dag(*[Task(f"t{i}", func=slow) for i in range(4)])
        start = time.perf_counter()
        report = Runner(max_workers=4).run(dag)
        elapsed = time.perf_counter() - start
        self.assertTrue(report.succeeded)
        # Serial would take >= 1.2s; parallel should finish well under 0.9s.
        self.assertLess(elapsed, 0.9)

    def test_max_workers_bounds_concurrency(self):
        current = 0
        peak = 0
        lock = threading.Lock()

        def probe():
            nonlocal current, peak
            with lock:
                current += 1
                peak = max(peak, current)
            time.sleep(0.1)
            with lock:
                current -= 1

        dag = make_dag(*[Task(f"t{i}", func=probe) for i in range(6)])
        Runner(max_workers=2).run(dag)
        self.assertLessEqual(peak, 2)

    def test_outputs_recorded_in_report(self):
        dag = make_dag(Task("answer", func=lambda: 42))
        report = Runner().run(dag)
        self.assertEqual(report.results["answer"].output, 42)
        self.assertEqual(report.counts(), {"succeeded": 1})
        json.dumps(report.to_dict())  # report must be JSON-serializable


class TestRetriesAndFailure(unittest.TestCase):
    def test_retry_eventually_succeeds(self):
        attempts = {"n": 0}

        def flaky():
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("not yet")
            return "ok"

        dag = make_dag(Task("flaky", func=flaky, retries=5, retry_delay=0.01))
        report = Runner().run(dag)
        self.assertTrue(report.succeeded)
        self.assertEqual(report.results["flaky"].attempts, 3)

    def test_retry_exhaustion_fails(self):
        def always_fail():
            raise RuntimeError("boom")

        dag = make_dag(Task("bad", func=always_fail, retries=2, retry_delay=0.01))
        report = Runner().run(dag)
        self.assertFalse(report.succeeded)
        result = report.results["bad"]
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.attempts, 3)  # 1 initial + 2 retries
        self.assertIn("boom", result.error)

    def test_exponential_backoff_delays(self):
        delays = []
        dag = make_dag(Task(
            "bad", func=lambda: (_ for _ in ()).throw(RuntimeError("x")),
            retries=3, retry_delay=0.1, retry_max_delay=0.25,
        ))
        Runner(sleep=delays.append).run(dag)
        self.assertEqual(delays, [0.1, 0.2, 0.25])  # doubled, then capped

    def test_failure_skips_dependents_not_siblings(self):
        ran = []
        dag = make_dag(
            Task("fail", func=lambda: (_ for _ in ()).throw(RuntimeError("x"))),
            Task("child", func=lambda: ran.append("child"), depends_on=["fail"]),
            Task("grandchild", func=lambda: ran.append("gc"), depends_on=["child"]),
            Task("sibling", func=lambda: ran.append("sibling")),
        )
        report = Runner().run(dag)
        self.assertEqual(report.results["fail"].status, "failed")
        self.assertEqual(report.results["child"].status, "skipped")
        self.assertEqual(report.results["grandchild"].status, "skipped")
        self.assertEqual(report.results["sibling"].status, "succeeded")
        self.assertEqual(ran, ["sibling"])  # skipped tasks never execute

    def test_timeout_marks_task_timed_out(self):
        dag = make_dag(
            Task("slow", func=lambda: time.sleep(2), timeout=0.1),
            Task("after", func=lambda: 1, depends_on=["slow"]),
        )
        start = time.perf_counter()
        report = Runner().run(dag)
        self.assertLess(time.perf_counter() - start, 1.0)
        self.assertEqual(report.results["slow"].status, "timed_out")
        self.assertEqual(report.results["after"].status, "skipped")


class TestShellTasksAndSpec(unittest.TestCase):
    def test_shell_command_output_captured(self):
        dag = make_dag(Task("echo", command=[sys.executable, "-c", "print('hello')"]))
        report = Runner().run(dag)
        self.assertTrue(report.succeeded)
        self.assertEqual(report.results["echo"].output, "hello")

    def test_shell_nonzero_exit_fails_with_stderr(self):
        dag = make_dag(Task(
            "bad",
            command=[sys.executable, "-c", "import sys; sys.stderr.write('nope'); sys.exit(3)"],
        ))
        report = Runner().run(dag)
        self.assertEqual(report.results["bad"].status, "failed")
        self.assertIn("nope", report.results["bad"].error)

    def test_shell_timeout_kills_process(self):
        dag = make_dag(Task(
            "sleepy",
            command=[sys.executable, "-c", "import time; time.sleep(5)"],
            timeout=0.2,
        ))
        start = time.perf_counter()
        report = Runner().run(dag)
        self.assertLess(time.perf_counter() - start, 2.0)
        self.assertEqual(report.results["sleepy"].status, "timed_out")

    def test_from_dict_spec(self):
        dag = DAG.from_dict({
            "name": "spec-wf",
            "tasks": [
                {"name": "one", "command": [sys.executable, "-c", "print(1)"]},
                {"name": "two", "command": [sys.executable, "-c", "print(2)"],
                 "depends_on": ["one"], "retries": 1},
            ],
        })
        report = Runner().run(dag)
        self.assertTrue(report.succeeded)
        self.assertEqual(report.workflow, "spec-wf")


class TestStateAndResume(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dag-test-")
        self.state = os.path.join(self.dir, "state.json")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_state_file_written(self):
        dag = make_dag(Task("a", func=lambda: 1))
        Runner(state_path=self.state).run(dag)
        with open(self.state) as fh:
            saved = json.load(fh)
        self.assertEqual(saved["tasks"]["a"]["status"], "succeeded")
        self.assertTrue(saved["succeeded"])

    def test_resume_skips_succeeded_reruns_failed(self):
        calls = {"a": 0, "b": 0}
        should_fail = {"b": True}

        def task_a():
            calls["a"] += 1
            return "a"

        def task_b():
            calls["b"] += 1
            if should_fail["b"]:
                raise RuntimeError("b is broken")
            return "b"

        dag = make_dag(
            Task("a", func=task_a),
            Task("b", func=task_b, depends_on=["a"]),
        )
        runner = Runner(state_path=self.state)
        first = runner.run(dag)
        self.assertFalse(first.succeeded)
        self.assertEqual(calls, {"a": 1, "b": 1})

        should_fail["b"] = False  # "fix" the task, then resume
        second = runner.run(dag, resume=True)
        self.assertTrue(second.succeeded)
        self.assertEqual(calls["a"], 1)  # a was NOT re-run
        self.assertEqual(calls["b"], 2)  # b was retried on resume
        self.assertEqual(second.run_id, first.run_id)

    def test_fresh_run_ignores_previous_state(self):
        calls = {"n": 0}

        def fn():
            calls["n"] += 1

        dag = make_dag(Task("a", func=fn))
        runner = Runner(state_path=self.state)
        runner.run(dag)
        runner.run(dag)  # no resume flag: everything runs again
        self.assertEqual(calls["n"], 2)


class TestCLI(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dag-cli-")
        self.spec = os.path.join(self.dir, "spec.json")
        with open(self.spec, "w") as fh:
            json.dump({
                "name": "cli-wf",
                "tasks": [
                    {"name": "one", "command": [sys.executable, "-c", "print('hi')"]},
                ],
            }, fh)

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_cli_validate_and_run(self):
        from dagrunner.cli import main

        self.assertEqual(main(["validate", self.spec]), 0)
        state = os.path.join(self.dir, "state.json")
        self.assertEqual(main(["run", self.spec, "--state", state]), 0)
        self.assertEqual(main(["run", self.spec, "--state", state, "--resume"]), 0)

    def test_cli_bad_spec_returns_2(self):
        from dagrunner.cli import main

        bad = os.path.join(self.dir, "bad.json")
        with open(bad, "w") as fh:
            json.dump({"tasks": [
                {"name": "a", "command": ["true"], "depends_on": ["b"]},
                {"name": "b", "command": ["true"], "depends_on": ["a"]},
            ]}, fh)
        self.assertEqual(main(["validate", bad]), 2)


if __name__ == "__main__":
    unittest.main()
