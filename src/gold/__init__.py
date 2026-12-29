"""Gold Delta Lake processing, reconciliation, and gated publication."""

from .publish import publish_gold_batch, publish_latest_gold_batch

__all__ = ["publish_gold_batch", "publish_latest_gold_batch"]
