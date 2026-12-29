import unittest
from itertools import product

from xgovernor_crosssolve.matrix import Cell, rank


def replay(rows, **options):
    scripts = {k: k.encode() for k in "ABCD"[:len(rows[0])]}
    cells = {(i, k): Cell(None if v is None else {"v": bool(v)}, "")
             for i, row in enumerate(rows) for k, v in zip(scripts, row)}
    return rank(list(range(len(rows))), scripts, cells, **options)


class MatrixTests(unittest.TestCase):
    def test_first_round_all_binary_matrices(self):
        for values in product(range(2), repeat=9):
            rows = [values[i:i+3] for i in (0, 3, 6)]
            result = replay(rows)
            self.assertEqual(result.winner, max(range(3), key=lambda i: sum(rows[i])))

    def test_weight_changes_winner_and_reports_impact(self):
        rows = [[1, 0], [0, 1], [1, 0], [1, 1], [1, 1]]
        ranking = replay(rows)
        self.assertAlmostEqual(ranking.columns["A"]["weight"], 1.3609640474)
        self.assertAlmostEqual(ranking.columns["B"]["weight"], 1.4854752972)
        self.assertGreater(ranking.scores[1], ranking.scores[0])
        self.assertEqual(ranking.winner, 3)
        self.assertEqual(ranking.columns["B"]["winner_without"], 0)
        self.assertTrue(ranking.columns["B"]["changes_winner"])
        self.assertIn([0, 3], ranking.columns["B"]["unique_pairs"])
        self.assertEqual(replay(rows, entropy_weight=0).scores[0], 0.5)
        self.assertEqual(replay([[1, 0], [1, 0]], weighting="entropy").scores[0], 0.5)

    def test_unknown_excludes_whole_column(self):
        result = replay([[1, 0], [None, 1]])
        self.assertEqual(list(result.columns), ["B"])
        self.assertEqual(result.scores, {0: 0, 1: 1})

    def test_conflicting_claims_abstain(self):
        scripts = {"a": b'# crosssolve: {"input":[1,2],"expected":0}',
                   "b": b'# crosssolve: {"input":[1,2],"expected":1}'}
        cells = {(row, col): Cell({"v": row == col}, "") for row in scripts for col in scripts}
        result = rank(["b", "a"], scripts, cells)
        self.assertEqual(set(result.excluded), set(scripts))
        self.assertIsNone(result.winner)
        self.assertEqual(result.scores, {})

    def test_no_usable_columns_never_breaks_a_tie_by_dispatch_order(self):
        for result in (replay([[], []]), replay([[None], [None]])):
            self.assertIsNone(result.winner)
            self.assertEqual(result.scores, {})
        only = replay([[0], [0]]).columns["A"]
        self.assertIsNone(only["winner_without"])
        self.assertFalse(only["changes_winner"])

    def test_partial_checks_relative_scoring_and_reranking(self):
        scripts = {"suite": b"checks"}
        cells = {(r, "suite"): Cell({str(i): i < passed for i in range(97)}, "")
                 for r, passed in zip("ABC", (88, 83, 97))}
        initial = rank(list("AB"), scripts, cells)
        self.assertEqual(initial.columns["suite"]["relative"]["A"], 1)
        result = rank(list("ABC"), scripts, cells)
        col = result.columns["suite"]
        self.assertEqual(col["check_count"], 97)
        self.assertAlmostEqual(col["absolute"]["A"], 88/97)
        self.assertAlmostEqual(col["relative"]["A"], 5/14)
        self.assertAlmostEqual(result.scores["A"], 5/14)
        self.assertEqual(result.scores["B"], 0)
        self.assertEqual(result.scores["C"], 1)
        self.assertEqual(result.winner, "C")
        self.assertIn(["A", "B"], col["unique_pairs"])
        self.assertEqual(result.scores, col["relative"])

    def test_tied_columns_are_neutral_regardless_of_raw_rate(self):
        for passed in (0, 1, 3, 4):
            cells = {(r, "suite"): Cell({str(i): i < passed for i in range(4)}, "")
                     for r in "AB"}
            result = rank(list("AB"), {"suite": b"checks"}, cells)
            self.assertEqual(result.scores, {"A": 0.5, "B": 0.5})
            self.assertEqual(result.columns["suite"]["absolute"]["A"], passed / 4)

    def test_equal_partial_scores_use_per_check_entropy(self):
        scripts = {"constant": b"one", "split": b"two"}
        cells = {}
        for row in "AB":
            cells[row, "constant"] = Cell({"first": True, "second": False}, "")
            cells[row, "split"] = Cell({"second": row == "A", "first": row == "B"}, "")
        result = rank(list("AB"), scripts, cells)
        self.assertEqual(result.columns["constant"]["entropy"], 0)
        self.assertEqual(result.columns["split"]["entropy"], 1)
        self.assertEqual(result.scores, {"A": 0.5, "B": 0.5})

    def test_more_checks_do_not_buy_more_votes(self):
        scripts = {"long": b"long", "short": b"short"}
        cells = {}
        for row in "AB":
            cells[row, "long"] = Cell({str(i): row == "A" for i in range(97)}, "")
            cells[row, "short"] = Cell({"one": row == "B"}, "")
        self.assertEqual(rank(list("AB"), scripts, cells).scores, {"A": 0.5, "B": 0.5})
