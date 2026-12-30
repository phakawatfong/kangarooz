# Phase 6 — Cost, Security, MCP, Synthesis & Demo (Weeks 6–8)

**Status:** not started, except a first dashboard and [demo script](../demo.md) from Phase 4

## Goal
Turn the project into a presentable whole: one-page architecture doc, dashboard and demo.

## Questions to answer
- Cost: what production costs at 1k and 5k trades/s, and what drives it.
- Security: IAM, secrets, least privilege, read-only roles. Known gap: Metabase admins can read the lake credentials.
- Observability: consumer lag, throughput, alert latency, age of the alert baselines.
- MCP access model: read-only named tools, no free-form SQL.

## Decisions (ADRs)
- ADR-010 MCP access model

## Deliverables
- One-page architecture doc: diagram, ADR links, failure modes, what changes at 100×
- Metabase dashboard: price, VWAP and volume are done (Phase 4); anomaly timeline and precision/recall are not
- Optional: MCP server; AWS demo via OpenTofu (Fargate or Lightsail), then destroy
- 2-minute project walkthrough: script written, not yet rehearsed
