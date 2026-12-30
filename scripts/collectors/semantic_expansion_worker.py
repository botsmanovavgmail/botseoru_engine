"""Disabled legacy semantic-expansion worker.

All collection must go through semantic_expansion_durable_worker so task
outcomes are journaled and lineage-verified before registry state changes.
"""
from __future__ import annotations


def process_pending_tasks(*args, **kwargs):
    """Reject legacy callers instead of mutating queue state outside its journal."""
    raise RuntimeError(
        "Legacy semantic-expansion collection is disabled: direct task-status "
        "updates bypass the durable queue journal. Use "
        "scripts.collectors.semantic_expansion_durable_worker instead."
    )


def main() -> None:
    process_pending_tasks()


if __name__ == "__main__":
    main()
