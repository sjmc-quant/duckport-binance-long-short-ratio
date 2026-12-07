"""The three long/short ratios: REST endpoint, archive column and table column of each."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Metric:
    name: str
    column: str
    endpoint: str
    archive_column: str
    label: str


# Table column order.
ALL_METRICS = (
    Metric("top_account", "top_account_long_short_ratio", "topLongShortAccountRatio",
           "count_toptrader_long_short_ratio", "大户账户数多空比"),
    Metric("global_account", "global_account_long_short_ratio", "globalLongShortAccountRatio",
           "count_long_short_ratio", "多空持仓人数比"),
    Metric("top_position", "top_position_long_short_ratio", "topLongShortPositionRatio",
           "sum_toptrader_long_short_ratio", "大户持仓量多空比"),
)
BY_NAME = {m.name: m for m in ALL_METRICS} | {m.column: m for m in ALL_METRICS}
VALUE_COLUMNS = tuple(m.column for m in ALL_METRICS)


def parse_metrics(raw: str) -> tuple[Metric, ...]:
    """Empty means all three. Names or column names, any order; result is in table order."""
    names = [part.strip().lower() for part in raw.split(",") if part.strip()]
    if not names:
        return ALL_METRICS
    unknown = [name for name in names if name not in BY_NAME]
    if unknown:
        raise ValueError(f"METRICS 含未知指标: {', '.join(unknown)}；可选 {', '.join(m.name for m in ALL_METRICS)}")
    chosen = {BY_NAME[name] for name in names}
    return tuple(m for m in ALL_METRICS if m in chosen)
