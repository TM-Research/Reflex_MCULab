# MCU Lab operating instructions

Read [START-HERE.md](START-HERE.md) and [README-AI.md](README-AI.md) before using hardware. This checkout ships as a simulator with placeholder IDs. Never use the simulator to attest a physical result.

- For status, use read-only checks. Do not infer permission to reset or flash from a request to inspect a device.
- For an authorized same-image refresh, match the board and relay, then use exactly one procedure in `docs/boards/`. Verify prerequisites before executing any write. Never run every Markdown block in sequence.
- Stop on missing tools, mismatched identity, unexpected power, uncertain wiring or unresolved writes. Preserve power during a possible write. Never use stale logs as evidence.
- Report the step that failed, evidence paths, serial reply, energy window and final relay state. Distinguish PASS, SKIPPED, BLOCKED and FAIL. Keep private identifiers, firmware dumps and local configurations out of Git.
