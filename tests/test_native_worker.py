import unittest
from unittest.mock import patch

from mercury import native_worker as worker


class NativeWorkerTest(unittest.TestCase):
    def test_identity_and_scope(self):
        with patch.object(worker.proxy, "served_mycelium", return_value="a" * 32):
            with self.assertRaises(ValueError):
                worker.NativeTurn("b" * 32, "c" * 32, "d" * 32)
            turn = worker.NativeTurn("a" * 32, "c" * 32, "d" * 32)
        with patch.object(worker.proxy, "lantern_start", return_value={}) as start:
            worker.invoke(turn, "lantern_worker_start", {"message": "check"})
            self.assertEqual(start.call_args.kwargs["admission"], turn)
        self.assertIsNone(worker.proxy.current_admission())
        for name, args in [("skill_manage", {}), ("request_local_task", {}),
                           ("lantern_worker_start", {"_origin_question": "override"})]:
            with self.assertRaises(ValueError):
                worker.invoke(turn, name, args)


class GraphTest(unittest.TestCase):
    def test_scope_and_arguments(self):
        from mercury import codegraph_local as graph
        with patch.object(graph, "configured", return_value=("/bin/true", {"test": "/tmp"})), \
                patch.object(graph.subprocess, "run") as run:
            for args in (("elsewhere", "query", "x"), ("test", "index", "x"),
                         ("test", "query", "--path")):
                with self.assertRaises(ValueError):
                    graph.lookup(*args)
            run.assert_not_called()
            run.return_value.stdout = "ok"
            self.assertEqual(graph.lookup("test", "callers", "sample"), "ok")
            self.assertEqual(run.call_args.args[0][-1], "sample")
