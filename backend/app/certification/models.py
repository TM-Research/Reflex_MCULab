"""Pydantic models for the certification surface of an ESP32-paper workload report.

Stage 1 of the certification/business decoupling (see docs/certification-decoupling-plan.md):
a TYPED VIEW over the certification fields the existing post-pass already writes into
report["summary"]. Models use extra="allow" so they tolerate the full (still dict-shaped)
payload while giving typed access to the stable fields. Later stages move the *production* of
these fields out of business code into a post-processor that returns these models directly.
"""
from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field


class GateItem(BaseModel):
    """One publication gate (whether a required piece of evidence is present/ok)."""
    model_config = ConfigDict(extra="allow")
    name: str
    status: str = "missing"
    why: Optional[str] = None
    source: Optional[str] = None
    label: Optional[str] = None


class PublicationVerdict(BaseModel):
    """The gold-publication readiness verdict."""
    model_config = ConfigDict(extra="allow")
    publication_ready: Optional[str] = None       # "ok" | "partial" | "missing"
    serial_transport: Optional[str] = None
    raw_onchip: Optional[str] = None
    matrix: Optional[str] = None
    blocking_gaps: int = 0
    required_gates: list[str] = Field(default_factory=list)


class Certification(BaseModel):
    """Typed view of a report's certification results (read-only in Stage 1)."""
    model_config = ConfigDict(extra="allow")
    publication_ready: Optional[str] = None
    publication_status: Optional[str] = None
    publication_error_count: int = 0
    publication_errors: list[Any] = Field(default_factory=list)
    evidence_matrix: dict[str, Any] = Field(default_factory=dict)
    repetition_evidence: dict[str, Any] = Field(default_factory=dict)
    run_lineage_evidence: dict[str, Any] = Field(default_factory=dict)
    statistical_rigor_evidence: dict[str, Any] = Field(default_factory=dict)
    publication_preset_validation: dict[str, Any] = Field(default_factory=dict)
    schema_validation: dict[str, Any] = Field(default_factory=dict)
    verdict: Optional[PublicationVerdict] = None
    gates: list[GateItem] = Field(default_factory=list)


# the summary keys this view extracts (kept here so producers + consumers agree)
SUMMARY_CERT_FIELDS = (
    "publication_ready", "publication_status", "publication_error_count", "publication_errors",
    "evidence_matrix", "repetition_evidence", "run_lineage_evidence",
    "statistical_rigor_evidence", "publication_preset_validation",
)
