"""Certification: typed post-processing view over a workload report.

Stage 1 boundary (additive, read-only). `certify(report)` returns a typed Certification built
from the certification fields the existing post-pass writes into the report; it does not mutate
the report or change behaviour. See docs/certification-decoupling-plan.md for the staged plan to
move certification *production* out of the business code behind this boundary.
"""
from __future__ import annotations

from typing import Any

from .models import Certification, GateItem, PublicationVerdict, SUMMARY_CERT_FIELDS

__all__ = ["Certification", "GateItem", "PublicationVerdict", "certify", "run_certification"]


def run_certification(report: dict[str, Any]) -> Certification:
    """Run the end-of-run certification pass over a workload report, in place.

    Single entry point replacing the repeated
    summarize_report -> refresh_evaluation_audit -> refresh_schema_validation triplet in the
    runner (identical calls + order, so the report stays byte-identical). Imports the post-pass
    functions lazily to avoid an import cycle (project_workloads -> certification ->
    project_workloads). Returns the typed Certification view as a convenience.
    """
    from backend.app import project_workloads as _pw

    report["summary"] = _pw.summarize_report(report)
    _pw.refresh_evaluation_audit(report)
    _pw.refresh_schema_validation(report)
    return certify(report)


def certify(report: dict[str, Any]) -> Certification:
    """Build a typed Certification view from a finished workload report (read-only)."""
    summary = report.get("summary") if isinstance(report.get("summary"), dict) else {}
    data: dict[str, Any] = {k: summary[k] for k in SUMMARY_CERT_FIELDS if k in summary}
    if isinstance(report.get("schema_validation"), dict):
        data["schema_validation"] = report["schema_validation"]
    audit = summary.get("evaluation_audit") if isinstance(summary.get("evaluation_audit"), dict) else {}
    if isinstance(audit.get("verdict"), dict):
        data["verdict"] = PublicationVerdict(**audit["verdict"])
    gates = summary.get("publication_gates") or summary.get("blocking_components")
    if isinstance(gates, list):
        data["gates"] = [GateItem(**g) for g in gates if isinstance(g, dict) and "name" in g]
    return Certification(**data)
