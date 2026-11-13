"""Execute policy forwarding offline without Airflow or any service."""
import ast
import logging
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock


class InhibitionCleanupTests(unittest.TestCase):
    def load(self, config, policy):
        source = Path(__file__).resolve().parents[1] / 'dags/oscar_db_housekeeping_cleanup.py'
        tree = ast.parse(source.read_text())
        fn = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == 'clean_inhibition_evidence')
        fn.decorator_list = []
        forward = Mock(return_value={'batches': 1})
        namespace = dict(housekeeping_config=config, policy_for=lambda context, family: policy,
                         clean_retained_inhibition=forward, logger=logging.getLogger(__name__))
        exec(compile(ast.Module(body=[fn], type_ignores=[]), str(source), 'exec'), namespace)
        return namespace['clean_inhibition_evidence'], forward

    def test_effective_policy_and_master_enable_are_forwarded(self):
        for master in (True, False):
            fn, forward = self.load(SimpleNamespace(ENABLE_DATABASE_CLEANUP=master, DRY_RUN_MODE=False),
                                    {'enabled': True, 'retention_days': 7})
            fn()
            forward.assert_called_once_with(retention_enabled=master, retention_days=7)

    def test_dry_run_never_calls_owner(self):
        fn, forward = self.load(SimpleNamespace(ENABLE_DATABASE_CLEANUP=True, DRY_RUN_MODE=True),
                                {'enabled': True, 'retention_days': 30})
        fn()
        forward.assert_not_called()


if __name__ == '__main__':
    unittest.main()
