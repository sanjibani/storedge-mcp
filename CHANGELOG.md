# Changelog

All notable changes to this project will be documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-07-08

### Added

- First MCP for StorEdge (Storable Edge) - the self-storage management platform.
- 26 tools covering tenants, units, leads, ledgers, insurance, tasks, move-in/out pipeline, surcharge.
- OAuth 1.0 one-legged auth (RFC 5849) with custom body-hash signing (authlib's stock signer drops JSON bodies - we wrote our own).
- Typed exception hierarchy surfacing StorEdge's `meta.error_code` and `meta.request_id`.
- respx + pytest-asyncio test suite (64 tests, all green).
- ruff + mypy --strict clean.
- isError-compliance (Blackwell audit / MCPTox): every tool raises on failure so FastMCP sets `isError: true`.
- JSONL audit logging via `STOREDGE_AUDIT_LOG` env var (or stderr default).
