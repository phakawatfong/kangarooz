# ADR-004: Object storage — Garage locally → S3 on AWS

Status: Accepted    Date: 2026-10-17    Owner: Kids

## Decision

**Object storage with the S3 API.** In production, a managed service that keeps several copies. In local development, Garage stands in for it. Switching is a config change (endpoint + credentials).

## 1. Driving requirement

Must-haves:
1. S3-compatible API
2. Move to the cloud (AWS S3) without code changes

Production requirement: trades survive the loss of a disk or a zone, storage grows by up to ~1.3 TB a month, and regulated data can be locked against deletion.

The options below compare the **local stand-in**, which only has to be free, light and speak the same API.

## 2. Alternatives considered

| Option | Strengths | Weaknesses |
|---|---|---|
| **Garage** | Lightweight, single container, S3 API; supports geo-distributed clusters | Implements a subset of the S3 API (e.g. no object versioning / object lock); small community |
| **SeaweedFS** | S3 gateway, scales well | More components to run (master + volume + filer servers) |
| **MinIO CE** | Most complete S3 compatibility | Community Edition archived (Apr 2026) → no fixes or security patches; commercial edition is paid |
| **Local filesystem** | Simplest | No S3 API → local and cloud code paths differ (fails must-have #2) |
| **AWS S3** | Managed, durable, scales | Costs money; not local — **it's the cloud target, not a competitor** |

## 3. Deciding axis

**It came down to operational simplicity vs S3 API completeness.** Simplicity mattered more: Garage is a single container that's light on RAM, and the lakehouse only uses basic S3 calls (PUT / GET / LIST / multipart upload) that Garage supports. SeaweedFS needs master + volume + filer servers.

## 4. What I gave up

1. Partial S3 API (no versioning / object lock, limited lifecycle rules)
2. Durability in local development: one copy on one disk. Never use this setup for real data
3. Smaller community
4. Local ≠ cloud auth — Garage uses its own access keys, not IAM roles/policies, so the security model is only exercised on AWS

## 5. What would change my mind

1. Need object versioning → **S3**
2. Need auditability or regulatory retention (object lock) → **S3**
3. A provider without object lock or region choice can't be used for regulated data
4. Need a shared environment for a team → skip local, **go straight to S3**
5. Spike shows Garage lacks an S3 call DuckDB/Spark needs → **SeaweedFS**
