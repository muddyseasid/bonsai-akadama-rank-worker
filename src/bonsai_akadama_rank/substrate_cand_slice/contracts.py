"""Typed contracts for candidate akadama substrate mix intake and sharding."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class SubstrateMixCandidate:
    """Single kiln-lot candidate blend of akadama, pumice, and lava rock."""

    species_group: str
    mix_sku: str
    lot_seq: int
    repot_day: int
    granule_mm: float
    air_porosity_pct: float
    water_retention_pct: float
    substrate_ph: float
    cec_meq: float
    fines_dust_pct: float = 2.0
    target_relevance: float = 0.5
    is_padding: bool = False
    source_shard: str = "nursery-a"
    #: Wet disintegration (slaking) percentage: high for low-temperature
    #: under-fired akadama that powders after water contact and compacts.
    wet_slaking_pct: float = 0.0

    def canonical_key(self) -> tuple[str, str, int]:
        """Return deterministic ordering and deduplication key."""
        return (self.species_group, self.mix_sku, int(self.lot_seq))

    def to_dict(self) -> dict[str, Any]:
        """Serialize candidate into JSON-safe mapping."""
        return {
            "species_group": self.species_group,
            "mix_sku": self.mix_sku,
            "lot_seq": int(self.lot_seq),
            "repot_day": int(self.repot_day),
            "granule_mm": float(self.granule_mm),
            "air_porosity_pct": float(self.air_porosity_pct),
            "water_retention_pct": float(self.water_retention_pct),
            "substrate_ph": float(self.substrate_ph),
            "cec_meq": float(self.cec_meq),
            "fines_dust_pct": float(self.fines_dust_pct),
            "target_relevance": float(self.target_relevance),
            "is_padding": bool(self.is_padding),
            "source_shard": self.source_shard,
            "wet_slaking_pct": float(self.wet_slaking_pct),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SubstrateMixCandidate:
        """Construct a candidate record from a plain dictionary."""
        return cls(
            species_group=str(raw["species_group"]),
            mix_sku=str(raw["mix_sku"]),
            lot_seq=int(raw["lot_seq"]),
            repot_day=int(raw.get("repot_day", 1)),
            granule_mm=float(raw["granule_mm"]),
            air_porosity_pct=float(raw["air_porosity_pct"]),
            water_retention_pct=float(raw["water_retention_pct"]),
            substrate_ph=float(raw["substrate_ph"]),
            cec_meq=float(raw["cec_meq"]),
            fines_dust_pct=float(raw.get("fines_dust_pct", 2.0)),
            target_relevance=float(raw.get("target_relevance", 0.5)),
            is_padding=bool(raw.get("is_padding", False)),
            source_shard=str(raw.get("source_shard", "nursery-a")),
            wet_slaking_pct=float(raw.get("wet_slaking_pct", 0.0)),
        )


@dataclass(frozen=True)
class SpeciesQuerySpec:
    """Query specification and causal repot-season gate for a bonsai species."""

    species_group: str
    cutoff_repot_day: int
    ideal_air_pct: float = 34.0
    ideal_water_pct: float = 38.0
    ideal_ph: float = 6.2
    min_granule_mm: float = 1.5
    max_fines_pct: float = 8.0
    top_k: int = 5
    #: Physical air-porosity floor enforced at the mix entry: lots below it are
    #: compacted/root-rot risk even when their dry dust screen passes.
    min_air_porosity_pct: float = 14.0
    #: Maximum tolerated wet slaking (powdering) percentage for under-fired lots.
    max_wet_slaking_pct: float = 30.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize query specification into dictionary form."""
        return {
            "species_group": self.species_group,
            "cutoff_repot_day": int(self.cutoff_repot_day),
            "ideal_air_pct": float(self.ideal_air_pct),
            "ideal_water_pct": float(self.ideal_water_pct),
            "ideal_ph": float(self.ideal_ph),
            "min_granule_mm": float(self.min_granule_mm),
            "max_fines_pct": float(self.max_fines_pct),
            "top_k": int(self.top_k),
            "min_air_porosity_pct": float(self.min_air_porosity_pct),
            "max_wet_slaking_pct": float(self.max_wet_slaking_pct),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SpeciesQuerySpec:
        """Build a query spec with safe horticultural defaults."""
        return cls(
            species_group=str(raw.get("species_group", "black_pine")),
            cutoff_repot_day=int(raw.get("cutoff_repot_day", 100)),
            ideal_air_pct=float(raw.get("ideal_air_pct", 34.0)),
            ideal_water_pct=float(raw.get("ideal_water_pct", 38.0)),
            ideal_ph=float(raw.get("ideal_ph", 6.2)),
            min_granule_mm=float(raw.get("min_granule_mm", 1.5)),
            max_fines_pct=float(raw.get("max_fines_pct", 8.0)),
            top_k=max(1, int(raw.get("top_k", 5))),
            min_air_porosity_pct=float(raw.get("min_air_porosity_pct", 14.0)),
            max_wet_slaking_pct=float(raw.get("max_wet_slaking_pct", 30.0)),
        )


@dataclass(frozen=True)
class RejectedCandidate:
    """Record describing why a candidate slot was excluded during slicing."""

    canonical_key: tuple[str, str, int]
    reason: str


@dataclass(frozen=True)
class SlicedBatch:
    """Deterministic, filtered, and sharded output of candidate intake."""

    species_group: str
    cutoff_repot_day: int
    shard_count: int
    valid_records: tuple[SubstrateMixCandidate, ...]
    shard_buckets: dict[int, tuple[SubstrateMixCandidate, ...]]
    rejected: tuple[RejectedCandidate, ...]
    masked_padding_count: int
    future_cutoff_count: int
    non_finite_count: int
    fines_or_sieve_count: int
    batch_digest: str
    #: Lots blocked at the entry for compaction / wet-powdering (under-fired akadama).
    compacted_lot_count: int = 0
