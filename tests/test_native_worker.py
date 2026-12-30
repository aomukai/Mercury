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
