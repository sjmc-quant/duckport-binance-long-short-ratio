"""Which USD-M USDT perpetuals to collect, by contract class, underlying type, sub type or name."""

from __future__ import annotations

import re
from dataclasses import dataclass

CRYPTO = "PERPETUAL"
TRADIFI = "TRADIFI_PERPETUAL"
PERP_TYPES = (CRYPTO, TRADIFI)
_TOKEN = re.compile(r"[a-z0-9_\-]{1,40}")


@dataclass(frozen=True)
class PerpInfo:
    symbol: str
    contract_type: str
    underlying_type: str
    sub_types: tuple[str, ...] = ()

    def tags(self) -> set[str]:
        tags = {self.symbol.lower(), self.underlying_type.lower()}
        tags.update(t.lower() for t in self.sub_types)
        if self.contract_type == CRYPTO:
            tags.add("crypto")
        elif self.contract_type == TRADIFI:
            tags.add("tradifi")
        tags.discard("")
        return tags


def unknown_info(symbol: str) -> PerpInfo:
    """A symbol exchangeInfo no longer lists (delisted long ago): taken as a crypto coin perp."""
    return PerpInfo(symbol, CRYPTO, "COIN", ())


@dataclass(frozen=True)
class SymbolFilter:
    include: frozenset[str] = frozenset()
    exclude: frozenset[str] = frozenset()

    def matches(self, info: PerpInfo) -> bool:
        tags = info.tags()
        if self.include and not tags & self.include:
            return False
        return not tags & self.exclude

    def describe(self) -> str:
        parts = sorted(self.include) + ["-" + t for t in sorted(self.exclude)]
        return ",".join(parts) or "all"

    def tokens(self) -> frozenset[str]:
        return self.include | self.exclude


def parse_symbol_types(raw: str) -> SymbolFilter:
    include, exclude = set(), set()
    for part in raw.split(","):
        token = part.strip().lower()
        if not token:
            continue
        target = include
        if token[0] in "-!":
            target, token = exclude, token[1:].strip()
        if not _TOKEN.fullmatch(token):
            raise ValueError(f"SYMBOL_TYPES 含非法项: {part.strip()!r}")
        target.add(token)
    return SymbolFilter(frozenset(include), frozenset(exclude))


def usdt_perps(exchange_info: dict, trading_only: bool = True) -> dict[str, PerpInfo]:
    """USDT-quoted perpetuals (crypto and TradFi) from fapi exchangeInfo."""
    out = {}
    for row in exchange_info.get("symbols", []):
        if row.get("quoteAsset") != "USDT" or row.get("contractType") not in PERP_TYPES:
            continue
        if trading_only and row.get("status") != "TRADING":
            continue
        symbol = row["symbol"]
        out[symbol] = PerpInfo(symbol, row["contractType"], row.get("underlyingType") or "",
                               tuple(row.get("underlyingSubType") or ()))
    return out


def unmatched_tokens(symbol_filter: SymbolFilter, infos) -> list[str]:
    """Filter tokens no listed symbol carries (likely typos)."""
    seen = set()
    for info in infos:
        seen |= info.tags()
    return sorted(symbol_filter.tokens() - seen)
