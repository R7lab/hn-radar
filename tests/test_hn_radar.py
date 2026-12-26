"""Comprehensive unit & protocol tests for HN-Radar (pure stdlib client, CLI & MCP 2025-03-26)."""

from __future__ import annotations

import io
import json
import unittest
from typing import Any

import hn_client
import hn_radar


def _make_fake_http(routes: dict[str, Any]):
    """Build a deterministic fake http_get_json callable for offline tests."""
    calls: list[tuple[str, dict[str, Any] | None]] = []

    def _getter(url: str, params: dict[str, Any] | None = None, timeout_s: float = 15.0) -> Any:
        calls.append((url, dict(params) if params else None))
        if url in routes:
            val = routes[url]
            if isinstance(val, Exception):
                raise val
            if callable(val):
                return val(url, params, timeout_s)
            return val
        raise KeyError(f"Unexpected HTTP call: {url} params={params}")

    return _getter, calls


class TestHNClientParsing(unittest.TestCase):
    def test_html_to_clean_text_restores_truncated_links_and_paragraphs(self) -> None:
        raw = (
            'Acme Corp | Remote | $180k-$220k<p>'
            'Apply at <a href="https://acme.example.com/careers/senior-rust-engineer" rel="nofollow">'
            'https://acme.example.com/careers/senior-...</a><br>'
            'Contact <a href="mailto:jobs@acme.example.com"></a> or check '
            '<a href="https://acme.example.com/docs">our docs</a> &amp; more.'
        )
        text = hn_client.html_to_clean_text(raw)
        assert text is not None
        self.assertIn("Acme Corp | Remote | $180k-$220k", text)
        self.assertIn("https://acme.example.com/careers/senior-rust-engineer", text)
        self.assertIn("jobs@acme.example.com", text)
        self.assertIn("our docs & more.", text)
        self.assertIn("\n\n", text)

    def test_extract_urls_and_obfuscated_emails(self) -> None:
        raw = (
            '<a href="https://example.org/jobs/">Jobs</a> '
            '<a href="mailto:Talent@Example.ORG?subject=HN">Email</a> '
            'Also ping hiring [at] example [dot] io or founder (at) sub (dot) example (dot) dev '
            'or ops {at} cloud {dot} ai.'
        )
        clean = hn_client.html_to_clean_text(raw)
        urls = hn_client.extract_urls_from_html(raw, clean)
        emails = hn_client.extract_emails(raw, clean)
        self.assertEqual(urls, ["https://example.org/jobs/"])
        self.assertEqual(
            emails,
            [
                "talent@example.org",
                "hiring@example.io",
                "founder@sub.example.dev",
                "ops@cloud.ai",
            ],
        )

    def test_salary_filters_out_funding_numbers(self) -> None:
        funding_only = "Acme raised $50M Series B at $1B valuation and hit $20M ARR."
        self.assertIsNone(hn_client.extract_salary_hint("Acme | SF | Onsite", funding_only))

        with_salary = "Acme raised $50M Series B. Comp: $190k - $240k + equity."
        self.assertEqual(
            hn_client.extract_salary_hint("Acme | SF | Onsite", with_salary),
            "$190k - $240k + equity",
        )

        hourly = "Contract role paying $120/hr for experienced systems engineers."
        self.assertEqual(hn_client.extract_salary_hint("", hourly), "$120/hr")

    def test_parse_who_is_hiring_comment_structured_fields(self) -> None:
        comment = {
            "id": 99001,
            "author": "cto_jane",
            "created_at": "2026-12-01T16:00:00Z",
            "text": (
                "R7Labs | San Francisco, CA | REMOTE (US/EU) | Senior Rust Engineer, Staff ML Engineer | "
                "$200k-$260k + equity | VISA<p>"
                'Building pure-HTTP developer tools. Apply: '
                '<a href="https://r7ai.xyz/jobs/rust">https://r7ai.xyz/jobs/...</a> or '
                'jobs [at] r7ai [dot] xyz.'
            ),
            "children": [{"id": 99002, "author": "cand1", "text": "Sent an email!"}],
        }
        rec = hn_client.parse_who_is_hiring_comment(
            comment=comment,
            thread_id=88000,
            thread_title="Ask HN: Who is hiring? (December 2026)",
            scraped_at="2026-12-26T00:00:00Z",
        )
        assert rec is not None
        self.assertEqual(rec["company"], "R7Labs")
        self.assertEqual(rec["location"], "San Francisco, CA")
        self.assertTrue(rec["isRemote"])
        self.assertTrue(rec["isVisa"])
        self.assertEqual(rec["salaryHint"], "$200k-$260k + equity")
        self.assertEqual(rec["roles"], ["Senior Rust Engineer", "Staff ML Engineer"])
        self.assertEqual(rec["emails"], ["jobs@r7ai.xyz"])
        self.assertEqual(rec["urls"], ["https://r7ai.xyz/jobs/rust"])
        self.assertEqual(rec["replyCount"], 1)

    def test_parse_who_is_hiring_negated_remote_and_visa(self) -> None:
        comment = {
            "id": 99010,
            "author": "hr_bot",
            "text": (
                "LocalCorp | New York, NY | ONSITE (not remote) | Backend Engineer<p>"
                "No visa sponsorship available. Must be authorized to work in the US."
            ),
            "children": [],
        }
        rec = hn_client.parse_who_is_hiring_comment(
            comment=comment,
            thread_id=88000,
            thread_title="Ask HN: Who is hiring? (December 2026)",
            scraped_at="2026-12-26T00:00:00Z",
        )
        assert rec is not None
        self.assertFalse(rec["isRemote"])
        self.assertTrue(rec["isOnsite"])
        self.assertFalse(rec["isVisa"])

    def test_parse_item_id_variants(self) -> None:
        self.assertEqual(hn_client.parse_item_id(51052051), 51052051)
        self.assertEqual(hn_client.parse_item_id("51052051"), 51052051)
        self.assertEqual(hn_client.parse_item_id("https://news.ycombinator.com/item?id=51052051"), 51052051)
        self.assertIsNone(hn_client.parse_item_id(True))
        self.assertIsNone(hn_client.parse_item_id("not-an-id"))
        self.assertIsNone(hn_client.parse_item_id(0))

    def test_flatten_comment_tree_dfs_and_dead_skip(self) -> None:
        root = {
            "id": 100,
            "title": "Show HN: Pure-Stdlib MCP",
            "children": [
                {
                    "id": 101,
                    "parent_id": 100,
                    "author": "alice",
                    "text": "Top level 1",
                    "points": 12,
                    "children": [
                        {
                            "id": 102,
                            "parent_id": 101,
                            "author": None,
                            "text": None,  # deleted placeholder
                            "children": [
                                {
                                    "id": 103,
                                    "parent_id": 102,
                                    "author": "bob",
                                    "text": "Nested reply under deleted node",
                                    "children": [],
                                }
                            ],
                        }
                    ],
                },
                {
                    "id": 104,
                    "parent_id": 100,
                    "author": "carol",
                    "text": "Top level 2",
                    "children": [],
                },
            ],
        }
        rows = hn_client.flatten_comment_tree(root, max_depth=5, max_items=10, scraped_at="2026-12-26T00:00:00Z")
        self.assertEqual([r["id"] for r in rows], [101, 103, 104])
        self.assertEqual([r["depth"] for r in rows], [0, 2, 0])

        # max_depth=0 returns only direct top-level comments
        top_only = hn_client.flatten_comment_tree(root, max_depth=0, max_items=10, scraped_at="2026-12-26T00:00:00Z")
        self.assertEqual([r["id"] for r in top_only], [101, 104])


class TestHNRadarMCPAndCLI(unittest.TestCase):
    def _sample_routes(self) -> dict[str, Any]:
        return {
            f"{hn_client.FIREBASE_BASE}/topstories.json": [1001, 1002, 1003],
            f"{hn_client.FIREBASE_BASE}/item/1001.json": {
                "id": 1001,
                "type": "story",
                "title": "Show HN: Zero-Dep Python MCP Server",
                "url": "https://r7ai.xyz/hn",
                "by": "r7lab",
                "score": 142,
                "descendants": 38,
                "time": 1798200000,
            },
            f"{hn_client.FIREBASE_BASE}/item/1002.json": {
                "id": 1002,
                "type": "story",
                "title": "Low score story",
                "url": "https://example.com/low",
                "by": "someone",
                "score": 5,
                "descendants": 1,
                "time": 1798200100,
            },
            f"{hn_client.FIREBASE_BASE}/item/1003.json": {
                "id": 1003,
                "deleted": True,
            },
            f"{hn_client.ALGOLIA_BASE}/search": {
                "nbHits": 1,
                "nbPages": 1,
                "hits": [
                    {
                        "objectID": "2001",
                        "title": "Post-Quantum TLS 1.3 in 2026",
                        "url": "https://pqc.r7ai.xyz",
                        "author": "r7lab",
                        "points": 310,
                        "num_comments": 89,
                        "created_at": "2026-12-20T12:00:00Z",
                        "created_at_i": 1797768000,
                        "_tags": ["story", "author_r7lab"],
                    }
                ],
            },
            f"{hn_client.ALGOLIA_BASE}/search_by_date": lambda url, params, t: (
                {
                    "nbHits": 1,
                    "nbPages": 1,
                    "hits": [
                        {
                            "objectID": "88000",
                            "title": "Ask HN: Who is hiring? (December 2026)",
                            "author": "whoishiring",
                            "_tags": ["story", "author_whoishiring"],
                        }
                    ],
                }
                if (params or {}).get("tags") == "story,author_whoishiring"
                else {
                    "nbHits": 1,
                    "nbPages": 1,
                    "hits": [
                        {
                            "objectID": "2002",
                            "title": "Show HN: Recent Rust Tool",
                            "url": "https://example.org/rust",
                            "author": "dev1",
                            "points": 77,
                            "num_comments": 14,
                            "created_at": "2026-12-25T10:00:00Z",
                            "created_at_i": 1798192800,
                            "_tags": ["story", "show_hn"],
                        }
                    ],
                }
            ),
            f"{hn_client.ALGOLIA_BASE}/items/88000": {
                "id": 88000,
                "title": "Ask HN: Who is hiring? (December 2026)",
                "children": [
                    {
                        "id": 88001,
                        "author": "founder_a",
                        "text": "AlphaAI | REMOTE | Senior Rust Engineer | $210k | jobs@alpha.ai",
                        "children": [],
                    },
                    {
                        "id": 88002,
                        "author": "founder_b",
                        "text": "BetaCorp | New York, NY | ONSITE (not remote) | Go Engineer",
                        "children": [],
                    },
                ],
            },
            f"{hn_client.ALGOLIA_BASE}/items/51052051": {
                "id": 51052051,
                "title": "Launch HN: Fast Engine",
                "children": [
                    {
                        "id": 51052100,
                        "parent_id": 51052051,
                        "author": "pg",
                        "text": "Great launch!",
                        "points": 55,
                        "children": [
                            {
                                "id": 51052101,
                                "parent_id": 51052100,
                                "author": "founder",
                                "text": "Thanks!",
                                "points": 19,
                                "children": [],
                            }
                        ],
                    }
                ],
            },
        }

    def test_mcp_tool_definitions_match_glama_grade_a_standards(self) -> None:
        self.assertEqual(
            [t["name"] for t in hn_radar.MCP_TOOL_DEFINITIONS],
            ["get_hn_feed_and_search", "extract_hn_who_is_hiring", "get_hn_comment_tree"],
        )
        for tool in hn_radar.MCP_TOOL_DEFINITIONS:
            self.assertIn("annotations", tool)
            self.assertTrue(tool["annotations"]["readOnlyHint"])
            self.assertFalse(tool["annotations"]["destructiveHint"])
            self.assertTrue(tool["annotations"]["idempotentHint"])
            self.assertTrue(tool["annotations"]["openWorldHint"])
            self.assertIn("inputSchema", tool)
            self.assertFalse(tool["inputSchema"].get("additionalProperties", True))
            self.assertIn("outputSchema", tool)
            self.assertIn("https://apify.com/r7lab/hacker-news-intelligence-api", tool["description"])
            self.assertIn("https://r7ai.xyz/mcp/v1/hacker-news", tool["description"])

    def test_mcp_initialize_ping_list_and_three_tools(self) -> None:
        getter, _ = _make_fake_http(self._sample_routes())
        runtime = hn_radar.HNRadarRuntime(http_get_json=getter, transport="stdio")

        init_resp = runtime.handle_mcp_rpc_message({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
        assert init_resp is not None
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-03-26")
        self.assertEqual(init_resp["result"]["serverInfo"]["name"], "hn-radar")

        self.assertIsNone(
            runtime.handle_mcp_rpc_message({"jsonrpc": "2.0", "method": "notifications/initialized"})
        )

        ping_resp = runtime.handle_mcp_rpc_message({"jsonrpc": "2.0", "id": 2, "method": "ping"})
        assert ping_resp is not None
        self.assertEqual(ping_resp["result"], {})

        list_resp = runtime.handle_mcp_rpc_message({"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
        assert list_resp is not None
        self.assertEqual(len(list_resp["result"]["tools"]), 3)

        # 1a. get_hn_feed_and_search -> auto feed mode with min_points
        feed_resp = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {"feed": "top", "min_points": 50}},
            }
        )
        assert feed_resp is not None
        res_feed = feed_resp["result"]
        self.assertFalse(res_feed["isError"])
        self.assertEqual(res_feed["structuredContent"]["data"]["mode"], "feed")
        self.assertEqual(res_feed["structuredContent"]["data"]["count"], 1)
        self.assertEqual(res_feed["structuredContent"]["data"]["records"][0]["id"], 1001)
        self.assertEqual(json.loads(res_feed["content"][0]["text"]), res_feed["structuredContent"])

        # 1b. get_hn_feed_and_search -> auto search mode triggered by query
        search_resp = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {"query": "post-quantum"}},
            }
        )
        assert search_resp is not None
        self.assertEqual(search_resp["result"]["structuredContent"]["data"]["mode"], "search")
        self.assertEqual(search_resp["result"]["structuredContent"]["data"]["records"][0]["id"], 2001)

        # 2. extract_hn_who_is_hiring -> remote_only + query filter
        hire_resp = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "extract_hn_who_is_hiring",
                    "arguments": {"hiring_month": "2026-12", "remote_only": True, "query": "rust"},
                },
            }
        )
        assert hire_resp is not None
        hire_data = hire_resp["result"]["structuredContent"]["data"]
        self.assertEqual(hire_data["mode"], "who_is_hiring")
        self.assertEqual(hire_data["count"], 1)
        self.assertEqual(hire_data["records"][0]["company"], "AlphaAI")
        self.assertTrue(hire_data["records"][0]["isRemote"])

        # 3. get_hn_comment_tree -> URL input + DFS flatten
        tree_resp = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "get_hn_comment_tree",
                    "arguments": {
                        "item_id": "https://news.ycombinator.com/item?id=51052051",
                        "max_depth": 5,
                        "limit": 10,
                    },
                },
            }
        )
        assert tree_resp is not None
        tree_data = tree_resp["result"]["structuredContent"]["data"]
        self.assertEqual(tree_data["mode"], "item_comments")
        self.assertEqual(tree_data["count"], 2)
        self.assertEqual([r["depth"] for r in tree_data["records"]], [0, 1])

    def test_mcp_error_modes_validation_timeout_and_upstream(self) -> None:
        getter, _ = _make_fake_http(self._sample_routes())
        runtime = hn_radar.HNRadarRuntime(http_get_json=getter, transport="stdio")

        # Unknown argument key -> invalid_arguments
        r1 = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {"bogus": 1}},
            }
        )
        assert r1 is not None
        self.assertTrue(r1["result"]["isError"])
        self.assertEqual(json.loads(r1["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # Out-of-range integer -> invalid_arguments
        r2 = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {"limit": 99}},
            }
        )
        assert r2 is not None
        self.assertTrue(r2["result"]["isError"])
        self.assertEqual(json.loads(r2["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # Bool passed as integer -> invalid_arguments
        r3 = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {"min_points": True}},
            }
        )
        assert r3 is not None
        self.assertTrue(r3["result"]["isError"])

        # Missing required item_id -> invalid_arguments
        r4 = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {"name": "get_hn_comment_tree", "arguments": {}},
            }
        )
        assert r4 is not None
        self.assertTrue(r4["result"]["isError"])
        self.assertEqual(json.loads(r4["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # Unresolvable hiring_month -> invalid_arguments
        r5 = runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 14,
                "method": "tools/call",
                "params": {"name": "extract_hn_who_is_hiring", "arguments": {"hiring_month": "February 1999"}},
            }
        )
        assert r5 is not None
        self.assertTrue(r5["result"]["isError"])
        self.assertEqual(json.loads(r5["result"]["content"][0]["text"])["error"], "invalid_arguments")

        # TimeoutError -> tool_timeout
        timeout_getter, _ = _make_fake_http({f"{hn_client.FIREBASE_BASE}/topstories.json": TimeoutError("timed out")})
        rt_to = hn_radar.HNRadarRuntime(http_get_json=timeout_getter, transport="stdio")
        r6 = rt_to.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 15,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {}},
            }
        )
        assert r6 is not None
        self.assertTrue(r6["result"]["isError"])
        self.assertEqual(json.loads(r6["result"]["content"][0]["text"])["error"], "tool_timeout")

        # Upstream RuntimeError -> tool_execution_error
        err_getter, _ = _make_fake_http({f"{hn_client.FIREBASE_BASE}/topstories.json": RuntimeError("HTTP 503")})
        rt_err = hn_radar.HNRadarRuntime(http_get_json=err_getter, transport="stdio")
        r7 = rt_err.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 16,
                "method": "tools/call",
                "params": {"name": "get_hn_feed_and_search", "arguments": {}},
            }
        )
        assert r7 is not None
        self.assertTrue(r7["result"]["isError"])
        self.assertEqual(json.loads(r7["result"]["content"][0]["text"])["error"], "tool_execution_error")

    def test_stdio_ndjson_loop_and_cli(self) -> None:
        getter, _ = _make_fake_http(self._sample_routes())
        in_buf = io.StringIO(
            "\n".join(
                [
                    json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
                    json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
                    json.dumps(
                        [
                            {"jsonrpc": "2.0", "id": 2, "method": "ping"},
                            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
                        ]
                    ),
                    "{invalid-json",
                ]
            )
            + "\n"
        )
        out_buf = io.StringIO()
        rc = hn_radar.run_stdio_mcp(stdin=in_buf, stdout=out_buf, http_get_json=getter)
        self.assertEqual(rc, 0)
        lines = [json.loads(ln) for ln in out_buf.getvalue().splitlines() if ln.strip()]
        self.assertEqual(len(lines), 3)
        self.assertEqual(lines[0]["result"]["protocolVersion"], "2025-03-26")
        self.assertIsInstance(lines[1], list)
        self.assertEqual(len(lines[1]), 2)
        self.assertEqual(lines[2]["error"]["code"], -32700)

        # CLI JSON & Markdown table modes
        cli_out = io.StringIO()
        cli_err = io.StringIO()
        code = hn_radar.main(["--mode", "who_is_hiring", "--remote-only", "--json"], http_get_json=getter, stdout=cli_out, stderr=cli_err)
        self.assertEqual(code, 0)
        parsed = json.loads(cli_out.getvalue())
        self.assertEqual(parsed["count"], 1)
        self.assertEqual(parsed["records"][0]["company"], "AlphaAI")

        tbl_out = io.StringIO()
        code2 = hn_radar.main(["--mode", "feed", "--limit", "5"], http_get_json=getter, stdout=tbl_out, stderr=cli_err)
        self.assertEqual(code2, 0)
        self.assertIn("Show HN: Zero-Dep Python MCP Server", tbl_out.getvalue())


if __name__ == "__main__":
    unittest.main()
