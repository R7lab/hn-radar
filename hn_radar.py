#!/usr/bin/env python3
"""HN-Radar — Zero-Key Hacker News Feeds, Algolia Search, Comment Trees & Who Is Hiring Leads.

Zero external dependencies (Python 3.12+ stdlib only).

Provides:
  1. Pure-stdlib CLI across 4 modes (`feed`, `search`, `who_is_hiring`, `item_comments`):
       hn-radar --mode feed --feed top --limit 10
       hn-radar --mode search --query "post-quantum" --days-back 30 --json
       hn-radar --mode who_is_hiring --remote-only --query rust --limit 10
       hn-radar --mode item_comments --item-id 51052051 --max-depth 3 --limit 15
  2. Local MCP 2025-03-26 NDJSON stdio server (`hn-radar --stdio` / `hn-radar-mcp`)
     exposing the exact same 3 Glama Grade-A tools as `https://r7ai.xyz/hn/api/mcp` with
     identical `annotations`, `inputSchema`, `outputSchema`, and `structuredContent`:
       - `get_hn_feed_and_search`
       - `extract_hn_who_is_hiring`
       - `get_hn_comment_tree`
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from typing import Any

import hn_client

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_NAME = "hn-radar"
MCP_SERVER_VERSION = "1.0.0"
MCP_MAX_BATCH_SIZE = 20
DEFAULT_TOOL_TIMEOUT_S = 25.0

PUBLIC_BASE_URL = "https://r7ai.xyz/hn"
GITHUB_REPO_URL = "https://github.com/R7lab/hn-radar"
REMOTE_MCP_URL = "https://r7ai.xyz/hn/api/mcp"
X402_REST_URL = "https://r7ai.xyz/mcp/v1/hacker-news"
APIFY_ACTOR_URL = "https://apify.com/r7lab/hacker-news-intelligence-api"

CAP_HN_MAX_ITEMS = 25
CLI_HN_MAX_ITEMS = 1000

VALID_FEEDS = frozenset(hn_client.VALID_FEEDS)
VALID_TAGS = frozenset(hn_client.VALID_TAGS)
VALID_SORT_BY = frozenset(hn_client.VALID_SORT_BY)

_MCP_META_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "tool": {"type": "string"},
        "elapsed_ms": {"type": "integer"},
        "web_ui": {"type": "string"},
        "github": {"type": "string"},
        "remaining_free_calls_this_hour": {"type": "integer"},
        "bulk_unlimited_apify": {"type": "string"},
        "bulk_actor_apify": {"type": "string"},
        "x402_rest_api": {"type": "string"},
        "open_source_mcp": {"type": "string"},
        "transport": {"type": "string"},
    },
    "required": ["server", "tool", "elapsed_ms"],
}


def _envelope_output_schema(data_schema: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            "tool": {"type": "string"},
            "data": data_schema,
            "_meta": _MCP_META_OUTPUT_SCHEMA,
        },
        "required": ["tool", "data", "_meta"],
    }


MCP_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "get_hn_feed_and_search",
        "description": (
            "Fetch live Hacker News Firebase feeds ('top', 'best', 'new', 'ask', 'show', 'jobs') or run "
            "full-text Algolia HN search filtered by tags, minimum points, sort order, and recency "
            "(`days_back`). Use this tool to browse live HN front-page/category streams or search HN stories, "
            "Show HN, Ask HN, and comments (use extract_hn_who_is_hiring to parse monthly 'Ask HN: Who is "
            "hiring?' threads into structured company/remote/salary/email job leads, or get_hn_comment_tree "
            "to fetch and flatten the recursive comment tree for a specific HN item_id). Parameter rules: "
            "optional `mode` ('feed' or 'search'); when `mode` is omitted, automatically selects 'search' if "
            "`query` is non-empty, `days_back > 0`, `tags` differs from 'story', or `sort_by='date'`, and "
            "selects 'feed' otherwise. In 'feed' mode, `feed` ('top' default, 'best', 'new', 'ask', 'show', "
            "'jobs') and `min_points` apply (`query`, `tags`, `sort_by`, `days_back` are ignored). In 'search' "
            "mode, `query` (max 120 chars), `tags` ('story' default, 'show_hn', 'ask_hn', 'comment', 'job', "
            "'poll', 'all'), `sort_by` ('relevance' default or 'date'), `min_points` (0-100000, default 0), "
            "and `days_back` (0-3650 days, 0 = all time) apply (`feed` is ignored). `limit` (integer 1-25, "
            "default 10) caps results in both modes. Returns JSON `{tool, data: {mode, count, records[], "
            "meta, elapsed_sec, bulk_actor_url}, _meta}`; invalid enums, out-of-range integers, or unknown "
            "keys return `isError: true` (`invalid_arguments`), upstream Firebase/Algolia failures return "
            "`isError: true` (`tool_execution_error`), timeouts return `isError: true` (`tool_timeout`), and "
            "zero matches return `count: 0`, `records: []`. Read-only public API query with zero state "
            "mutation, no API key required, unlimited via local Docker stdio (or 15 free calls/hour per IP on "
            "remote https://r7ai.xyz/hn/api/mcp), ~0.3-1.2s typical latency, 25s max timeout. For zero-rate-limit "
            "paid runs up to 60 items/call ($0.01 Base/Polygon USDC via x402 v2), call "
            f"POST {X402_REST_URL}; for bulk 1,000-record runs, use {APIFY_ACTOR_URL}."
        ),
        "annotations": {
            "title": "Fetch Hacker News Feeds or Run Algolia HN Search",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["feed", "search"],
                    "description": (
                        "Optional explicit mode: 'feed' (Firebase HN lists) or 'search' (Algolia HN full-text). "
                        "Omit to auto-select 'search' when query, days_back > 0, non-default tags, or sort_by='date' is set, else 'feed'."
                    ),
                },
                "feed": {
                    "type": "string",
                    "enum": ["top", "best", "new", "ask", "show", "jobs"],
                    "description": "Firebase HN feed for 'feed' mode (default 'top'; ignored in 'search' mode).",
                    "default": "top",
                },
                "query": {
                    "type": "string",
                    "description": "Full-text Algolia HN search keyword (e.g. 'rust', 'post-quantum', 'MCP'; triggers 'search' mode if mode omitted).",
                    "default": "",
                    "maxLength": 120,
                },
                "tags": {
                    "type": "string",
                    "enum": ["story", "show_hn", "ask_hn", "comment", "job", "poll", "all"],
                    "description": "Algolia content tag filter in 'search' mode (default 'story').",
                    "default": "story",
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["relevance", "date"],
                    "description": "Algolia result ordering in 'search' mode ('relevance' default or 'date').",
                    "default": "relevance",
                },
                "min_points": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 100000,
                    "description": "Minimum HN points/score threshold for both 'feed' and 'search' modes (0 = disabled).",
                    "default": 0,
                },
                "days_back": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 3650,
                    "description": "Restrict 'search' mode to items created within the last N days (0 = all time; triggers 'search' mode if mode omitted).",
                    "default": 0,
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": CAP_HN_MAX_ITEMS,
                    "description": f"Maximum stories or search hits to return (integer 1..{CAP_HN_MAX_ITEMS}, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": _envelope_output_schema(
            {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "enum": ["feed", "search"]},
                    "count": {"type": "integer"},
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "recordType": {"type": "string"},
                                "id": {"type": "integer"},
                                "title": {"type": ["string", "null"]},
                                "url": {"type": ["string", "null"]},
                                "domain": {"type": ["string", "null"]},
                                "author": {"type": ["string", "null"]},
                                "points": {"type": ["integer", "null"]},
                                "numComments": {"type": ["integer", "null"]},
                                "createdAt": {"type": ["string", "null"]},
                                "hnUrl": {"type": "string"},
                                "storyType": {"type": ["string", "null"]},
                            },
                        },
                    },
                    "meta": {"type": "object"},
                    "elapsed_sec": {"type": "number"},
                    "bulk_actor_url": {"type": "string"},
                },
                "required": [
                    "mode",
                    "count",
                    "records",
                    "meta",
                    "elapsed_sec",
                    "bulk_actor_url",
                ],
            }
        ),
    },
    {
        "name": "extract_hn_who_is_hiring",
        "description": (
            "Auto-discover the latest monthly 'Ask HN: Who is hiring?' thread (or a specified month) and "
            "extract structured hiring leads with parsed `company`, `location`, `isRemote`, `isOnsite`, "
            "`isHybrid`, `isVisa`, `salaryHint`, `roles[]`, `emails[]`, `urls[]`, and `rawText`. Use this "
            "tool specifically for structured engineering/tech job leads from monthly HN hiring threads (use "
            "get_hn_feed_and_search for general HN stories, Algolia search, or YC 'jobs' feed items, or "
            "get_hn_comment_tree to read raw nested comment threads on any HN story ID). All parameters are "
            "optional and combine with logical AND: `hiring_month` (max 40 chars, e.g. 'December 2026', "
            "'Dec 2026', or '2026-12'; omit to auto-discover the newest monthly thread), `remote_only` "
            "(boolean, default false; when true, returns only leads with `isRemote: true`), `query` (max 120 "
            "chars; case-insensitive multi-word filter matched across company, location, roles, salaryHint, "
            "and full comment text), and `limit` (integer 1-25, default 10). Returns JSON `{tool, data: "
            "{mode, count, records[], meta: {threadId, threadTitle, totalTopLevelComments, remoteOnly, "
            "queryFilter}, elapsed_sec, bulk_actor_url}, _meta}`; unresolvable `hiring_month` or unknown "
            "parameters return `isError: true` (`invalid_arguments`), upstream Algolia failures return "
            "`isError: true` (`tool_execution_error`), timeouts return `isError: true` (`tool_timeout`), and "
            "non-matching filters return `count: 0`, `records: []`. Read-only public API query with zero "
            "state mutation, no API key required, unlimited via local Docker stdio (or 15 free calls/hour per IP "
            "on remote https://r7ai.xyz/hn/api/mcp), ~0.5-1.5s typical latency, 25s max timeout. For zero-rate-limit "
            "paid runs up to 60 leads/call ($0.01 Base/Polygon USDC via x402 v2), call "
            f"POST {X402_REST_URL}; for full-thread extraction up to 1,000 leads, use {APIFY_ACTOR_URL}."
        ),
        "annotations": {
            "title": "Extract Structured Hacker News Who Is Hiring Job Leads",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "hiring_month": {
                    "type": "string",
                    "description": "Optional target month (e.g. 'December 2026', 'Dec 2026', '2026-12'). Omit to auto-discover the newest monthly thread.",
                    "default": "",
                    "maxLength": 40,
                },
                "remote_only": {
                    "type": "boolean",
                    "description": "When true, return only hiring leads parsed as remote-eligible (`isRemote: true`). Default false.",
                    "default": False,
                },
                "query": {
                    "type": "string",
                    "description": "Optional keyword filter across company, location, roles, salaryHint, and post text (e.g. 'rust', 'python ai').",
                    "default": "",
                    "maxLength": 120,
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": CAP_HN_MAX_ITEMS,
                    "description": f"Maximum structured hiring leads to return (integer 1..{CAP_HN_MAX_ITEMS}, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": _envelope_output_schema(
            {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "const": "who_is_hiring"},
                    "count": {"type": "integer"},
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "recordType": {"type": "string"},
                                "id": {"type": "integer"},
                                "threadId": {"type": "integer"},
                                "threadTitle": {"type": "string"},
                                "company": {"type": ["string", "null"]},
                                "location": {"type": ["string", "null"]},
                                "isRemote": {"type": "boolean"},
                                "isOnsite": {"type": "boolean"},
                                "isHybrid": {"type": "boolean"},
                                "isVisa": {"type": "boolean"},
                                "salaryHint": {"type": ["string", "null"]},
                                "roles": {"type": "array", "items": {"type": "string"}},
                                "emails": {"type": "array", "items": {"type": "string"}},
                                "urls": {"type": "array", "items": {"type": "string"}},
                                "commentUrl": {"type": "string"},
                            },
                        },
                    },
                    "meta": {"type": "object"},
                    "elapsed_sec": {"type": "number"},
                    "bulk_actor_url": {"type": "string"},
                },
                "required": [
                    "mode",
                    "count",
                    "records",
                    "meta",
                    "elapsed_sec",
                    "bulk_actor_url",
                ],
            }
        ),
    },
    {
        "name": "get_hn_comment_tree",
        "description": (
            "Fetch and flatten the recursive comment tree for any Hacker News story or comment ID in "
            "depth-first (DFS) reading order, returning nesting `depth`, `parentId`, `storyId`, `storyTitle`, "
            "`author`, cleaned plain `text`, `points`, `replyCount`, and `commentUrl` while automatically "
            "filtering out deleted/dead placeholders. Use this tool once you have a specific HN `item_id` "
            "or `news.ycombinator.com/item?id=...` URL to read community discussion (use "
            "get_hn_feed_and_search first to discover story IDs from live feeds or Algolia search, or "
            "extract_hn_who_is_hiring for structured company/salary/remote parsing of monthly hiring threads). "
            "Parameters: required `item_id` (1-120 chars; numeric HN ID such as '51052051' or full "
            "news.ycombinator.com/item?id=... URL), `max_depth` (integer 0-20, default 5; 0 returns direct "
            "top-level comments only), and `limit` (integer 1-25, default 15; caps flattened comments). "
            "Returns JSON `{tool, data: {mode, count, records[], meta: {itemIds, storiesFetched, storyTitles, "
            "maxDepth}, elapsed_sec, bulk_actor_url}, _meta}`; missing/invalid `item_id`, unknown keys, or "
            "out-of-range integers return `isError: true` (`invalid_arguments`), upstream Algolia failures "
            "return `isError: true` (`tool_execution_error`), timeouts return `isError: true` (`tool_timeout`), "
            "and items with zero comments return `count: 0`, `records: []`. Read-only public API query with "
            "zero state mutation, no API key required, unlimited via local Docker stdio (or 15 free calls/hour "
            "per IP on remote https://r7ai.xyz/hn/api/mcp), ~0.3-1.0s typical latency, 25s max timeout. For "
            "zero-rate-limit paid runs up to 60 comments/call ($0.01 Base/Polygon USDC via x402 v2), call "
            f"POST {X402_REST_URL}; for full-thread extraction up to 1,000 comments, use {APIFY_ACTOR_URL}."
        ),
        "annotations": {
            "title": "Fetch & Flatten Hacker News Story Comment Tree",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "item_id": {
                    "type": "string",
                    "description": "Numeric Hacker News story/comment ID (e.g. '51052051') or full news.ycombinator.com/item?id=... URL.",
                    "minLength": 1,
                    "maxLength": 120,
                },
                "max_depth": {
                    "type": "integer",
                    "minimum": 0,
                    "maximum": 20,
                    "description": "Maximum comment nesting depth (0 = top-level replies only, default 5).",
                    "default": 5,
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": CAP_HN_MAX_ITEMS,
                    "description": f"Maximum flattened comments to return in DFS reading order (integer 1..{CAP_HN_MAX_ITEMS}, default 15).",
                    "default": 15,
                },
            },
            "required": ["item_id"],
            "additionalProperties": False,
        },
        "outputSchema": _envelope_output_schema(
            {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "const": "item_comments"},
                    "count": {"type": "integer"},
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "recordType": {"type": "string"},
                                "id": {"type": "integer"},
                                "storyId": {"type": "integer"},
                                "storyTitle": {"type": ["string", "null"]},
                                "parentId": {"type": "integer"},
                                "depth": {"type": "integer"},
                                "author": {"type": ["string", "null"]},
                                "createdAt": {"type": ["string", "null"]},
                                "text": {"type": ["string", "null"]},
                                "points": {"type": ["integer", "null"]},
                                "replyCount": {"type": "integer"},
                                "commentUrl": {"type": "string"},
                            },
                        },
                    },
                    "meta": {"type": "object"},
                    "elapsed_sec": {"type": "number"},
                    "bulk_actor_url": {"type": "string"},
                },
                "required": [
                    "mode",
                    "count",
                    "records",
                    "meta",
                    "elapsed_sec",
                    "bulk_actor_url",
                ],
            }
        ),
    },
]

MCP_TOOL_NAMES = frozenset(t["name"] for t in MCP_TOOL_DEFINITIONS)


# ---------------------------------------------------------------------------
# Strict Argument Validation
# ---------------------------------------------------------------------------


def _validate_allowed_keys(arguments: dict[str, Any], allowed: frozenset[str], tool_name: str) -> None:
    unknown = sorted(set(arguments.keys()) - allowed)
    if unknown:
        raise ValueError(
            f"Unknown argument(s) for `{tool_name}`: {', '.join(unknown)}. "
            f"Allowed keys: {', '.join(sorted(allowed))}."
        )


def _validate_int(
    value: Any,
    *,
    default: int,
    minimum: int,
    maximum: int,
    field: str,
) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return default
        if not re.fullmatch(r"[+-]?\d+", stripped):
            raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
        parsed = int(stripped)
    elif isinstance(value, int):
        parsed = value
    else:
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if parsed < minimum or parsed > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum} (got {parsed}).")
    return parsed


def _validate_str(
    value: Any,
    *,
    default: str = "",
    max_length: int,
    field: str,
) -> str:
    if value is None:
        return default
    if not isinstance(value, str):
        raise ValueError(f"`{field}` must be a string.")
    trimmed = value.strip()
    if len(trimmed) > max_length:
        raise ValueError(f"`{field}` exceeds maximum length of {max_length} characters.")
    return trimmed


def _validate_bool(value: Any, *, default: bool, field: str) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    raise ValueError(f"`{field}` must be a boolean (true or false).")


# ---------------------------------------------------------------------------
# Runtime & MCP 2025-03-26 JSON-RPC Dispatcher
# ---------------------------------------------------------------------------


def _mcp_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _mcp_jsonrpc_error(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


class HNRadarRuntime:
    """Core runtime driving both the CLI and the local MCP 2025-03-26 stdio server."""

    def __init__(
        self,
        *,
        http_get_json: hn_client.HttpJsonGetter = hn_client.default_http_get_json,
        timeout_s: float = DEFAULT_TOOL_TIMEOUT_S,
        transport: str = "stdio",
    ) -> None:
        self.http_get_json = http_get_json
        self.timeout_s = timeout_s
        self.transport = transport

    def get_hn_feed_and_search(
        self,
        *,
        mode: str | None = None,
        feed: str = "top",
        query: str = "",
        tags: str = "story",
        sort_by: str = "relevance",
        min_points: int = 0,
        days_back: int = 0,
        limit: int = 10,
        max_limit_cap: int = CAP_HN_MAX_ITEMS,
    ) -> dict[str, Any]:
        clean_query = _validate_str(query, default="", max_length=120, field="query")
        clean_feed = _validate_str(feed, default="top", max_length=20, field="feed").lower() or "top"
        if clean_feed not in VALID_FEEDS:
            raise ValueError(f"`feed` must be one of: {', '.join(hn_client.VALID_FEEDS)}.")

        clean_tags = _validate_str(tags, default="story", max_length=20, field="tags").lower() or "story"
        if clean_tags not in VALID_TAGS:
            raise ValueError(f"`tags` must be one of: {', '.join(hn_client.VALID_TAGS)}.")

        clean_sort = _validate_str(sort_by, default="relevance", max_length=20, field="sort_by").lower() or "relevance"
        if clean_sort not in VALID_SORT_BY:
            raise ValueError("`sort_by` must be 'relevance' or 'date'.")

        pts = _validate_int(min_points, default=0, minimum=0, maximum=100_000, field="min_points")
        days = _validate_int(days_back, default=0, minimum=0, maximum=3650, field="days_back")
        lim = _validate_int(limit, default=10, minimum=1, maximum=max_limit_cap, field="limit")

        if mode is not None and (not isinstance(mode, str) or mode.strip() != ""):
            if not isinstance(mode, str):
                raise ValueError("`mode` must be 'feed' or 'search'.")
            resolved_mode = mode.strip().lower()
            if resolved_mode not in {"feed", "search"}:
                raise ValueError("`mode` must be 'feed' or 'search'.")
        else:
            if clean_query or days > 0 or clean_tags != "story" or clean_sort == "date":
                resolved_mode = "search"
            else:
                resolved_mode = "feed"

        result = hn_client.scrape_hacker_news(
            mode=resolved_mode,
            feed=clean_feed,
            query=clean_query,
            tags=clean_tags,
            sort_by=clean_sort,
            min_points=pts,
            days_back=days,
            max_items=lim,
            concurrency=10,
            timeout_s=self.timeout_s,
            http_get_json=self.http_get_json,
        )
        out = dict(result)
        out["count"] = len(out.get("records") or [])
        out["bulk_actor_url"] = APIFY_ACTOR_URL
        return out

    def extract_hn_who_is_hiring(
        self,
        *,
        hiring_month: str = "",
        remote_only: bool = False,
        query: str = "",
        limit: int = 10,
        max_limit_cap: int = CAP_HN_MAX_ITEMS,
    ) -> dict[str, Any]:
        clean_month = _validate_str(hiring_month, default="", max_length=40, field="hiring_month")
        clean_remote = _validate_bool(remote_only, default=False, field="remote_only")
        clean_query = _validate_str(query, default="", max_length=120, field="query")
        lim = _validate_int(limit, default=10, minimum=1, maximum=max_limit_cap, field="limit")

        result = hn_client.scrape_hacker_news(
            mode="who_is_hiring",
            hiring_month=clean_month,
            remote_only=clean_remote,
            query=clean_query,
            max_items=lim,
            timeout_s=self.timeout_s,
            http_get_json=self.http_get_json,
        )
        out = dict(result)
        out["count"] = len(out.get("records") or [])
        out["bulk_actor_url"] = APIFY_ACTOR_URL
        return out

    def get_hn_comment_tree(
        self,
        *,
        item_id: Any,
        max_depth: int = 5,
        limit: int = 15,
        max_limit_cap: int = CAP_HN_MAX_ITEMS,
    ) -> dict[str, Any]:
        if item_id is None:
            raise ValueError(
                "`item_id` is required for `get_hn_comment_tree` "
                "(e.g. '51052051' or 'https://news.ycombinator.com/item?id=51052051')."
            )
        if isinstance(item_id, bool):
            raise ValueError("`item_id` must be a numeric HN ID string or news.ycombinator.com/item?id=... URL.")
        if isinstance(item_id, int):
            raw_item = str(item_id)
        elif isinstance(item_id, str):
            raw_item = _validate_str(item_id, default="", max_length=120, field="item_id")
        else:
            raise ValueError("`item_id` must be a numeric HN ID string or news.ycombinator.com/item?id=... URL.")

        if not raw_item:
            raise ValueError(
                "`item_id` is required for `get_hn_comment_tree` "
                "(e.g. '51052051' or 'https://news.ycombinator.com/item?id=51052051')."
            )
        parsed_id = hn_client.parse_item_id(raw_item)
        if parsed_id is None:
            raise ValueError(
                f"Invalid `item_id`: {item_id!r}. "
                "Provide a numeric HN item ID (e.g. '51052051') or news.ycombinator.com/item?id=... URL."
            )

        depth = _validate_int(max_depth, default=5, minimum=0, maximum=20, field="max_depth")
        lim = _validate_int(limit, default=15, minimum=1, maximum=max_limit_cap, field="limit")

        result = hn_client.scrape_hacker_news(
            mode="item_comments",
            item_ids=[parsed_id],
            max_depth=depth,
            max_items=lim,
            concurrency=10,
            timeout_s=self.timeout_s,
            http_get_json=self.http_get_json,
        )
        out = dict(result)
        out["count"] = len(out.get("records") or [])
        out["bulk_actor_url"] = APIFY_ACTOR_URL
        return out

    def exec_mcp_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "get_hn_feed_and_search":
            _validate_allowed_keys(
                arguments,
                frozenset({"mode", "feed", "query", "tags", "sort_by", "min_points", "days_back", "limit"}),
                tool_name,
            )
            return self.get_hn_feed_and_search(
                mode=arguments.get("mode"),
                feed=arguments.get("feed", "top"),
                query=arguments.get("query", ""),
                tags=arguments.get("tags", "story"),
                sort_by=arguments.get("sort_by", "relevance"),
                min_points=arguments.get("min_points", 0),
                days_back=arguments.get("days_back", 0),
                limit=arguments.get("limit", 10),
                max_limit_cap=CAP_HN_MAX_ITEMS,
            )

        if tool_name == "extract_hn_who_is_hiring":
            _validate_allowed_keys(
                arguments,
                frozenset({"hiring_month", "remote_only", "query", "limit"}),
                tool_name,
            )
            return self.extract_hn_who_is_hiring(
                hiring_month=arguments.get("hiring_month", ""),
                remote_only=arguments.get("remote_only", False),
                query=arguments.get("query", ""),
                limit=arguments.get("limit", 10),
                max_limit_cap=CAP_HN_MAX_ITEMS,
            )

        if tool_name == "get_hn_comment_tree":
            _validate_allowed_keys(
                arguments,
                frozenset({"item_id", "max_depth", "limit"}),
                tool_name,
            )
            return self.get_hn_comment_tree(
                item_id=arguments.get("item_id"),
                max_depth=arguments.get("max_depth", 5),
                limit=arguments.get("limit", 15),
                max_limit_cap=CAP_HN_MAX_ITEMS,
            )

        raise KeyError(f"Unknown tool: {tool_name}")

    def handle_mcp_rpc_message(self, payload: Any) -> dict[str, Any] | None:
        if not isinstance(payload, dict):
            return _mcp_jsonrpc_error(None, -32600, "Invalid Request: JSON-RPC message must be an object.")
        if payload.get("jsonrpc") != "2.0":
            return _mcp_jsonrpc_error(
                payload.get("id"),
                -32600,
                "Invalid Request: `jsonrpc` must be '2.0'.",
            )
        method = payload.get("method")
        if not isinstance(method, str) or not method:
            return _mcp_jsonrpc_error(
                payload.get("id"),
                -32600,
                "Invalid Request: `method` must be a non-empty string.",
            )

        has_id = "id" in payload
        req_id = payload.get("id")
        params = payload.get("params")
        if params is None:
            params = {}
        elif not isinstance(params, dict):
            return _mcp_jsonrpc_error(req_id if has_id else None, -32602, "Invalid params: expected JSON object.")

        if method == "notifications/initialized" or (method.startswith("notifications/") and not has_id):
            return None

        if method == "initialize":
            instructions = (
                f"HN-Radar Local Stdio MCP Server v{MCP_SERVER_VERSION} by R7Lab: zero-dependency "
                "Hacker News Firebase feeds, Algolia full-text search, recursive DFS comment trees, "
                "and structured monthly 'Ask HN: Who is hiring?' lead extraction. "
                "Tools: get_hn_feed_and_search, extract_hn_who_is_hiring, get_hn_comment_tree. "
                f"Web UI: {PUBLIC_BASE_URL} | Remote MCP: {REMOTE_MCP_URL} | "
                f"Paid x402 API: {X402_REST_URL} ($0.01) | Bulk Apify PPE: {APIFY_ACTOR_URL}"
            )
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": MCP_SERVER_NAME,
                        "version": MCP_SERVER_VERSION,
                    },
                    "instructions": instructions,
                },
            )

        if method == "ping":
            return _mcp_jsonrpc_result(req_id, {})

        if method == "tools/list":
            return _mcp_jsonrpc_result(req_id, {"tools": MCP_TOOL_DEFINITIONS})

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _mcp_jsonrpc_error(req_id, -32602, "Invalid params: `name` must be a non-empty string.")
            tool_name = tool_name.strip()
            if tool_name not in MCP_TOOL_NAMES:
                return _mcp_jsonrpc_error(req_id, -32602, f"Unknown tool: {tool_name!r}")
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                return _mcp_jsonrpc_error(req_id, -32602, "Invalid params: `arguments` must be a JSON object.")

            t0 = time.monotonic()
            try:
                data = self.exec_mcp_tool(tool_name, arguments)
            except ValueError as exc:
                err_payload = {
                    "error": "invalid_arguments",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False, indent=2)}],
                        "isError": True,
                    },
                )
            except TimeoutError as exc:
                err_payload = {
                    "error": "tool_timeout",
                    "tool": tool_name,
                    "message": str(exc) or f"Tool `{tool_name}` exceeded {self.timeout_s}s timeout.",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False, indent=2)}],
                        "isError": True,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                err_payload = {
                    "error": "tool_execution_error",
                    "tool": tool_name,
                    "message": f"{type(exc).__name__}: {exc}",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False, indent=2)}],
                        "isError": True,
                    },
                )

            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            meta_footer = {
                "server": f"{MCP_SERVER_NAME}/{MCP_SERVER_VERSION}",
                "tool": tool_name,
                "elapsed_ms": elapsed_ms,
                "web_ui": PUBLIC_BASE_URL,
                "github": GITHUB_REPO_URL,
                "bulk_unlimited_apify": APIFY_ACTOR_URL,
                "bulk_actor_apify": APIFY_ACTOR_URL,
                "x402_rest_api": X402_REST_URL,
                "open_source_mcp": GITHUB_REPO_URL,
                "transport": self.transport,
            }
            envelope = {
                "tool": tool_name,
                "data": data,
                "_meta": meta_footer,
            }
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "content": [{"type": "text", "text": json.dumps(envelope, ensure_ascii=False, indent=2)}],
                    "structuredContent": envelope,
                    "isError": False,
                    "_meta": meta_footer,
                },
            )

        return _mcp_jsonrpc_error(req_id if has_id else None, -32601, f"Method not found: {method}")


def run_stdio_mcp(
    stdin: Any = None,
    stdout: Any = None,
    *,
    http_get_json: hn_client.HttpJsonGetter = hn_client.default_http_get_json,
    timeout_s: float = DEFAULT_TOOL_TIMEOUT_S,
) -> int:
    """Run HN-Radar as an MCP 2025-03-26 NDJSON stdio server."""
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout

    runtime = HNRadarRuntime(
        http_get_json=http_get_json,
        timeout_s=timeout_s,
        transport="stdio",
    )

    def _emit(obj: Any) -> None:
        out_stream.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
        out_stream.flush()

    try:
        for raw_line in in_stream:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").strip()
            else:
                line = str(raw_line).strip()
            if not line:
                continue

            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit(_mcp_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(payload, list):
                if not payload:
                    _emit(_mcp_jsonrpc_error(None, -32600, "Invalid Request: empty batch."))
                    continue
                if len(payload) > MCP_MAX_BATCH_SIZE:
                    _emit(
                        _mcp_jsonrpc_error(
                            None,
                            -32600,
                            f"Invalid Request: batch exceeds {MCP_MAX_BATCH_SIZE} messages.",
                        )
                    )
                    continue
                responses: list[dict[str, Any]] = []
                for item in payload:
                    resp_obj = runtime.handle_mcp_rpc_message(item)
                    if resp_obj is not None:
                        responses.append(resp_obj)
                if responses:
                    _emit(responses)
                continue

            resp_obj = runtime.handle_mcp_rpc_message(payload)
            if resp_obj is not None:
                _emit(resp_obj)
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


# ---------------------------------------------------------------------------
# Human-readable CLI table rendering
# ---------------------------------------------------------------------------


def _md_cell(val: Any, max_len: int = 56) -> str:
    text = "" if val is None else str(val).strip()
    if len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text.replace("|", "\\|").replace("\n", " ") or "—"


def render_cli_table(mode: str, data: dict[str, Any]) -> str:
    records = data.get("records") or []
    meta = data.get("meta") or {}

    if mode == "who_is_hiring":
        lines = [
            f"HN-Radar (who_is_hiring) | Thread: {meta.get('threadTitle') or meta.get('threadId')} | "
            f"Returned: {data['count']} | Elapsed: {data['elapsed_sec']}s",
        ]
        if not records:
            lines.append("No Who Is Hiring leads matched the current filters.")
            return "\n".join(lines)
        lines.append("| Company | Location | Remote | Salary | Roles | Emails |")
        lines.append("|---|---|---:|---|---|---|")
        for r in records:
            remote_flag = "Yes" if r.get("isRemote") else ("Hybrid" if r.get("isHybrid") else "No")
            roles_str = ", ".join((r.get("roles") or [])[:3])
            emails_str = ", ".join((r.get("emails") or [])[:2])
            lines.append(
                f"| {_md_cell(r.get('company'), 28)} | {_md_cell(r.get('location'), 24)} | "
                f"{remote_flag} | {_md_cell(r.get('salaryHint'), 22)} | "
                f"{_md_cell(roles_str, 34)} | {_md_cell(emails_str, 30)} |"
            )
        return "\n".join(lines)

    if mode == "item_comments":
        titles = meta.get("storyTitles") or []
        title_str = titles[0] if titles else str((meta.get("itemIds") or [""])[0])
        lines = [
            f"HN-Radar (item_comments) | Story: {title_str} | "
            f"Returned: {data['count']} | Max Depth: {meta.get('maxDepth')} | Elapsed: {data['elapsed_sec']}s",
        ]
        if not records:
            lines.append("No comments found for this Hacker News item.")
            return "\n".join(lines)
        lines.append("| Depth | Author | Replies | Comment |")
        lines.append("|---:|---|---:|---|")
        for r in records:
            indent = "  " * min(int(r.get("depth") or 0), 4)
            lines.append(
                f"| {r.get('depth', 0)} | {_md_cell(r.get('author'), 18)} | "
                f"{r.get('replyCount', 0)} | {indent}{_md_cell(r.get('text'), 64)} |"
            )
        return "\n".join(lines)

    # feed or search
    lines = [
        f"HN-Radar ({data.get('mode', mode)}) | Returned: {data['count']} | Elapsed: {data['elapsed_sec']}s",
    ]
    if not records:
        lines.append("No Hacker News items matched the current filters.")
        return "\n".join(lines)
    lines.append("| ID | Pts | Cmts | Author | Domain | Title |")
    lines.append("|---:|---:|---:|---|---|---|")
    for r in records:
        pts = "—" if r.get("points") is None else str(r["points"])
        cmts = "—" if r.get("numComments") is None else str(r["numComments"])
        lines.append(
            f"| {r.get('id')} | {pts} | {cmts} | {_md_cell(r.get('author'), 16)} | "
            f"{_md_cell(r.get('domain'), 24)} | {_md_cell(r.get('title') or r.get('text'), 54)} |"
        )
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hn-radar",
        description=(
            "Zero-key Hacker News feeds, Algolia search, comment trees & structured Who Is Hiring leads "
            "— pure Python stdlib CLI & MCP 2025-03-26 Server."
        ),
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Run as an MCP 2025-03-26 NDJSON stdio server.",
    )
    parser.add_argument(
        "--mode",
        choices=["feed", "search", "who_is_hiring", "item_comments"],
        default="feed",
        help="CLI mode: feed (default), search, who_is_hiring, or item_comments.",
    )
    parser.add_argument(
        "--feed",
        choices=list(hn_client.VALID_FEEDS),
        default="top",
        help="Firebase HN feed for --mode feed (default: top).",
    )
    parser.add_argument(
        "--query",
        default="",
        help="Search keyword for --mode search or filter keyword for --mode who_is_hiring.",
    )
    parser.add_argument(
        "--tags",
        choices=list(hn_client.VALID_TAGS),
        default="story",
        help="Algolia tag filter for --mode search (default: story).",
    )
    parser.add_argument(
        "--sort-by",
        choices=list(hn_client.VALID_SORT_BY),
        default="relevance",
        help="Algolia sort order for --mode search (default: relevance).",
    )
    parser.add_argument(
        "--min-points",
        type=int,
        default=0,
        help="Minimum HN points threshold for --mode feed or --mode search (default: 0).",
    )
    parser.add_argument(
        "--days-back",
        type=int,
        default=0,
        help="Restrict --mode search to the last N days (0 = all time).",
    )
    parser.add_argument(
        "--hiring-month",
        default="",
        help="Target month for --mode who_is_hiring (e.g. 'December 2026', '2026-12').",
    )
    parser.add_argument(
        "--remote-only",
        action="store_true",
        help="Only return remote-eligible leads for --mode who_is_hiring.",
    )
    parser.add_argument(
        "--item-id",
        default="",
        help="Numeric HN item ID or news.ycombinator.com/item?id=... URL for --mode item_comments.",
    )
    parser.add_argument(
        "--max-depth",
        type=int,
        default=5,
        help="Maximum comment nesting depth for --mode item_comments (0..20, default: 5).",
    )
    parser.add_argument(
        "--limit",
        "--max-items",
        dest="limit",
        type=int,
        default=None,
        help="Maximum records to return (default: 10 for feed/search/who_is_hiring, 15 for item_comments).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TOOL_TIMEOUT_S,
        help="Overall request timeout in seconds (default: 25.0).",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit structured JSON output instead of a formatted Markdown table.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Emit compact single-line JSON (implies --json).",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    http_get_json: hn_client.HttpJsonGetter = hn_client.default_http_get_json,
    stdout: Any = None,
    stderr: Any = None,
) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(raw_argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr

    if args.stdio:
        return run_stdio_mcp(
            http_get_json=http_get_json,
            timeout_s=args.timeout,
        )

    runtime = HNRadarRuntime(
        http_get_json=http_get_json,
        timeout_s=args.timeout,
        transport="cli",
    )
    default_limit = 15 if args.mode == "item_comments" else 10
    effective_limit = args.limit if args.limit is not None else default_limit

    try:
        if args.mode == "who_is_hiring":
            data = runtime.extract_hn_who_is_hiring(
                hiring_month=args.hiring_month,
                remote_only=args.remote_only,
                query=args.query,
                limit=effective_limit,
                max_limit_cap=CLI_HN_MAX_ITEMS,
            )
        elif args.mode == "item_comments":
            data = runtime.get_hn_comment_tree(
                item_id=args.item_id,
                max_depth=args.max_depth,
                limit=effective_limit,
                max_limit_cap=CLI_HN_MAX_ITEMS,
            )
        else:
            data = runtime.get_hn_feed_and_search(
                mode=args.mode,
                feed=args.feed,
                query=args.query,
                tags=args.tags,
                sort_by=args.sort_by,
                min_points=args.min_points,
                days_back=args.days_back,
                limit=effective_limit,
                max_limit_cap=CLI_HN_MAX_ITEMS,
            )
    except ValueError as exc:
        err.write(f"Error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        err.write(f"Error: {type(exc).__name__}: {exc}\n")
        return 1

    if args.json_output or args.compact:
        indent = None if args.compact else 2
        out.write(json.dumps(data, indent=indent, ensure_ascii=False) + "\n")
    else:
        out.write(render_cli_table(args.mode, data) + "\n")
    return 0


def main_stdio(argv: list[str] | None = None) -> int:
    """Entrypoint for `hn-radar-mcp` console script."""
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--stdio" not in raw_args:
        raw_args = ["--stdio", *raw_args]
    return main(raw_args)


if __name__ == "__main__":
    sys.exit(main())
