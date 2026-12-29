import unittest

from xgovernor_tasks.common.benchmark_util import VerificationError, oracle_identity, versioned_testcases
from xgovernor_tasks.generic.scorer import NoChecks, checks, verdict


class VerificationTests(unittest.TestCase):
    def test_revision_metadata_preserves_the_entire_checker_payload(self):
        script = b"\ncat <<'END'\n# xiaoo-testcases-version: 4\nEND\n"
        revised = versioned_testcases(versioned_testcases(script, 1), 2)
        self.assertTrue(revised.endswith(script))
        self.assertEqual(oracle_identity(revised), oracle_identity(script))
        self.assertNotEqual(oracle_identity(revised), oracle_identity(script + b"# note\n"))

    def test_only_lf_and_crlf_separate_checks(self):
        for output in (
            "FAIL a diagnostic\x0bPASS b\n",
            "PASS a\x1ePASS b\nFAIL c mismatch",
            "FAIL a text\rPASS b",
            "FAIL a text\fPASS b",
            "FAIL a text\x85PASS b",
            "FAIL a text\u2028PASS b",
            "FAIL a text\u2029PASS b",
            "FAIL a text\r",
        ):
            with self.subTest(output=output):
                with self.assertRaises(VerificationError) as error:
                    verdict(output, 1)
                self.assertEqual(error.exception.kind, "invalid_checker")
        self.assertEqual(verdict("PASS a\r\nFAIL b mismatch\n", 1).score, 0.5)

    def test_named_checks_are_published_only_after_validation(self):
        output = "PASS api/登录\r\nFAIL pkg::test[3] mismatch\n"
        received = []
        self.assertEqual(verdict(output, 1, on_checks=received.append), (0.5, output, False))
        self.assertEqual(checks(output), [
            {"result": "pass", "line": "PASS api/登录"},
            {"result": "fail", "line": "FAIL pkg::test[3] mismatch"},
        ])
        with self.assertRaises(VerificationError):
            verdict(output, 0, on_checks=received.append)
        with self.assertRaises(NoChecks):
            verdict("command crashed", 1, on_checks=received.append)
        self.assertEqual(received, [{"api/登录": True, "pkg::test[3]": False}])

    def test_invalid_checks_do_not_score(self):
        for output, code in (
            ("PASS a\nPASS a\nFAIL b went wrong", 1),
            ("PASS a\nFAIL a mismatch", 1),
            ("FAIL a missing\nFAIL a mismatch", 1),
            ("PASS a extra", 0),
            ("PASS", 0),
            ("FAIL a", 1),
            ("PASS a\ncase: FAIL b mismatch", 0),
            ("PASS a\nPASS b", 1),
            ("PASS a\nFAIL b mismatch", 0),
            ("FAIL a mismatch", 2),
            ("", 0),
            (" \n\t", 1),
        ):
            with self.subTest(output=output, code=code):
                with self.assertRaises(VerificationError) as error:
                    verdict(output, code)
                self.assertEqual(error.exception.kind, "invalid_checker")

    def test_execution_errors_take_precedence_over_incomplete_output(self):
        for code in (None, -9, 126, 127):
            with self.subTest(code=code):
                with self.assertRaises(VerificationError) as error:
                    verdict("PASS partial\nFAIL", code)
                self.assertEqual(error.exception.kind, "execution_error")

    def test_consistent_checks_score_product_behavior(self):
        for output, code, score in (
            ("PASS a\nPASS b", 0, 1.0),
            ("PASS a\nFAIL b expected 2 got 3", 1, 0.5),
            ("FAIL a mismatch", 1, 0.0),
        ):
            with self.subTest(output=output):
                self.assertEqual(verdict(output, code), (score, output, code == 0))
