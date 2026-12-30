import tempfile
import unittest
from pathlib import Path

from cynaps import Blocked, Outcome, OutcomeKind, PolicyDecision, Runtime, Tool, Uncertain
from demo import MockProvider, transfer_policy


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.now = 10
        self.provider = MockProvider(self.path / "provider.db")
        self.runtime = Runtime(self.path / "run.db", clock=lambda: self.now)
        self.runtime.register("pay", Tool(self.provider.execute, self.provider.reconcile,
                                          "pay", transfer_policy, True))
        self.run = self.runtime.start("operator", {"max_amount": 20, "destinations": ["vendor"]})
        self.runtime.approve(self.run, "pay", actor="operator", expires_at=20)
        self.args = {"amount": 5, "destination": "vendor"}

    def call(self, args=None):
        return self.runtime.step(self.run, "one", "pay", self.args if args is None else args)

    def test_payload_is_immutable(self):
        self.call()
        with self.assertRaises(ValueError):
            self.call({"amount": 6, "destination": "vendor"})
        self.assertEqual(self.provider.count(), 1)

    def test_scope_and_actor_must_match(self):
        with self.assertRaises(ValueError):
            self.runtime.approve(self.run, "pay", actor="other", expires_at=20)
        self.runtime.register("pay", Tool(self.provider.execute, self.provider.reconcile,
                                          "another-scope", transfer_policy, True))
        with self.assertRaises(Blocked):
            self.call()
        self.assertEqual(self.provider.count(), 0)

    def test_policy_exception_and_invalid_return_fail_closed(self):
        def broken(*_):
            raise RuntimeError("bad policy")

        for policy in (broken, lambda *_: PolicyDecision("yes", "invalid")):
            self.runtime.register("pay", Tool(self.provider.execute, self.provider.reconcile, "pay", policy, True))
            with self.assertRaises(Blocked):
                self.call()
        self.assertEqual(self.provider.count(), 0)

    def test_timeout_after_commit_reconciles_even_when_approval_expired(self):
        def lost_response(key, args):
            self.provider.execute(key, args)
            raise TimeoutError()

        self.runtime.register("pay", Tool(lost_response, self.provider.reconcile, "pay", transfer_policy, True))
        with self.assertRaises(Uncertain):
            self.call()
        self.now = 21
        self.assertEqual(self.call()["amount"], 5)
        self.assertEqual(self.provider.count(), 1)
        self.assertEqual(self.runtime.inspect(self.run)["actions"][0]["attempts"], 1)

    def test_non_idempotent_provider_never_retries_ambiguous_attempt(self):
        calls = []

        def execute(key, args):
            calls.append(key)
            raise TimeoutError()

        self.runtime.register("pay", Tool(execute, lambda *_: Outcome(OutcomeKind.ABSENT),
                                          "pay", transfer_policy, False))
        with self.assertRaises(Uncertain):
            self.call()
        with self.assertRaises(Uncertain):
            self.call()
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
