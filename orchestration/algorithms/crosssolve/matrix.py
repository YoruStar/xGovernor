"""Deterministic ranking of a complete round. No agent or host dependencies."""
from __future__ import annotations

import json
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from math import fsum, log2


class Verdict(StrEnum):
    PASS = "pass"
    FAIL = "fail"
    INVALID_TEST = "invalid_test"
    INFRA_ERROR = "infra_error"
    TIMEOUT = "timeout"
    UNKNOWN = "unknown"

    @property
    def retryable(self):
        return self in (Verdict.INFRA_ERROR, Verdict.TIMEOUT, Verdict.UNKNOWN)


@dataclass(frozen=True)
class Cell:
    checks: dict[str, bool] | None
    feedback: str
    status: Verdict = Verdict.UNKNOWN
    error_fingerprint: str | None = None

    def __post_init__(self):
        if self.checks:
            object.__setattr__(self, "status", Verdict.PASS if all(self.checks.values()) else Verdict.FAIL)
        elif self.status in (Verdict.PASS, Verdict.FAIL):
            raise ValueError("a scored cell requires checks")

    @classmethod
    def error(cls, status: Verdict, message: str, *, exit_code=None):
        # Hash the full diagnostic before clipping feedback for the event log.
        signature = f"{status}\0{exit_code}\0{message.strip()}".encode()
        return cls(None, message[-1500:], status, sha256(signature).hexdigest())

    @property
    def verdict(self) -> bool | None:
        # Keep the v1 event's nullable boolean for existing consumers.
        return self.status == Verdict.PASS if self.checks else None

    @property
    def score(self) -> float | None:
        return sum(self.checks.values()) / len(self.checks) if self.checks else None


@dataclass(frozen=True)
class Ranking:
    winner: str | None
    scores: dict[str, float]
    columns: dict[str, dict]
    excluded: dict[str, str]


def conflicts(scripts: dict[str, bytes]) -> set[str]:
    """Quarantine explicit incompatible expectations under identical preconditions."""
    claims = {}
    for name, script in scripts.items():
        for line in script.splitlines():
            if not line.startswith(b"# crosssolve:"):
                continue
            try:
                claim = json.loads(line.split(b":", 1)[1])
                key = json.dumps(claim["input"], sort_keys=True)
                value = json.dumps(claim["expected"], sort_keys=True)
            except (ValueError, TypeError, KeyError, RecursionError):
                continue  # Optional annotations, never execute or interpret prose.
            claims.setdefault(key, {}).setdefault(value, set()).add(name)
    return {name for values in claims.values() if len(values) > 1
            for group in values.values() for name in group}


def binary_entropy(p: float) -> float:
    return -p * log2(p) - (1 - p) * log2(1 - p) if 0 < p < 1 else 0.0


def rank(rows: list[str], scripts: dict[str, bytes], cells: dict[tuple[str, str], Cell],
         *, entropy_weight: float = 0.5, weighting: str = "bounded") -> Ranking:
    """Rows and columns are in dispatch order. Only quarantined columns may have skipped cells."""
    if not rows:
        raise ValueError("ranking requires a product")
    excluded = {key: "conflicting expectations" for key in sorted(conflicts(scripts))}
    columns = {}
    for key in scripts:
        if key in excluded:
            continue
        if any((cell := cells.get((row, key))) and cell.status == Verdict.INVALID_TEST for row in rows):
            excluded[key] = Verdict.INVALID_TEST.value
            continue
        column = {row: cells[row, key] for row in rows}
        if any(not cell.checks for cell in column.values()):
            excluded[key] = "inconclusive execution"
            continue
        ids = column[rows[0]].checks.keys()
        if any(cell.checks.keys() != ids for cell in column.values()):
            excluded[key] = "inconsistent check IDs"
            continue

        # Average within a suite so splitting assertions cannot buy extra votes.
        absolute = {row: cell.score for row, cell in column.items()}
        # IDs are identical within this column. Normalize counts directly to
        # avoid subtracting nearly equal pass rates. Ties are neutral.
        counts = {row: sum(cell.checks.values()) for row, cell in column.items()}
        low, high = min(counts.values()), max(counts.values())
        relative = {row: (v - low) / (high - low) if high > low else 0.5
                    for row, v in counts.items()}
        # A check everyone fails has zero entropy even in a half-passing suite.
        h = fsum(binary_entropy(sum(c.checks[k] for c in column.values()) / len(rows))
                 for k in ids) / len(ids)
        weight = h if weighting == "entropy" else 1 + entropy_weight * h
        columns[key] = dict(check_count=len(ids), pass_rate=fsum(absolute.values()) / len(rows),
                            absolute=absolute, relative=relative, entropy=h, weight=weight)

    # When all columns are constant, pure entropy has zero total weight.
    # Report the actual fallback weights so the event can be replayed.
    if columns and not any(info["weight"] for info in columns.values()):
        for info in columns.values():
            info["weight"] = 1.0

    def select(skip=None):
        weights = {key: info["weight"] for key, info in columns.items() if key != skip}
        if not weights:
            # No evidence, including when removing the only usable column.
            return None, {}
        total = fsum(weights.values())
        scores = {row: fsum(w * columns[key]["relative"][row] for key, w in weights.items()) / total
                  if total else 0.0 for row in rows}
        best = max(scores.values())
        return next(row for row in rows if best - scores[row] <= 1e-12), scores

    winner, scores = select()
    for key, info in columns.items():
        info["winner_without"] = select(key)[0]
        info["changes_winner"] = info["winner_without"] is not None and info["winner_without"] != winner
        info["unique_pairs"] = [
            [a, b] for i, a in enumerate(rows) for b in rows[i + 1:]
            if [k for k in columns if columns[k]["relative"][a] != columns[k]["relative"][b]] == [key]
        ]
    return Ranking(winner, scores, columns, excluded)
