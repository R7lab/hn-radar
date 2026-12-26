# HN-Radar

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live HN-Radar](https://img.shields.io/badge/live-r7ai.xyz%2Fhn-f97316)](https://r7ai.xyz/hn)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26-0ea5e9)](https://r7ai.xyz/hn/api/mcp)
[![GHCR Multi-Arch](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-334155)](https://github.com/R7lab/hn-radar/pkgs/container/hn-radar)
[![Zero Dependencies](https://img.shields.io/badge/deps-Python%203.12%20stdlib-22c55e)](#)
[![Glama MCP Server](https://glama.ai/mcp/servers/R7lab/hn-radar/badges/score.svg)](https://glama.ai/mcp/servers/R7lab/hn-radar)
[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-r7lab-hn-radar-55bd52d9/badge.svg)](https://www.tensorblock.co/mcp/servers/github-r7lab-hn-radar-55bd52d9)


**Zero-Key Hacker News Feeds, Algolia Full-Text Search, Recursive Comment Trees & Structured "Ask HN: Who is hiring?" Job Leads — Pure Python 3.12 Stdlib (Zero Pip Dependencies), CLI & MCP `2025-03-26` Server.**

- **Live Web & MCP Landing Page**: [https://r7ai.xyz/hn](https://r7ai.xyz/hn)
- **Remote Streamable-HTTP MCP**: `https://r7ai.xyz/hn/api/mcp` *(Official MCP Registry: `io.github.R7lab/hn-radar`)*
- **Multi-Arch Docker Stdio MCP**: `docker run -i --rm ghcr.io/r7lab/hn-radar:1.0.0` *(or `:latest`)*
- **Pay-Per-Call x402 v2 REST (`$0.01` Base/Polygon USDC)**: `POST https://r7ai.xyz/mcp/v1/hacker-news` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **LIVE Apify Store Actor (PPE, up to 1,000 records/run)**: [apify.com/r7lab/hacker-news-intelligence-api](https://apify.com/r7lab/hacker-news-intelligence-api)

---

## Pure-Stdlib Hacker News Engine

HN-Radar runs with **zero external pip dependencies**, **zero API keys**, and `<45 MB` RAM footprint (`hn_client.py` + `hn_radar.py`):

| Capability | Upstream Public API | Highlights |
|---|---|---|
| **Live HN Feeds** | `hacker-news.firebaseio.com/v0` | Concurrent thread-pool fetch across `top`, `best`, `new`, `ask`, `show`, and `jobs` with `min_points` filtering & story type classification (`show_hn`, `ask_hn`, `launch_hn`, `tell_hn`, `job`, `poll`, `story`) |
| **Full-Text Algolia Search** | `hn.algolia.com/api/v1` | `search` (relevance) & `search_by_date` (chronological) with tag filters (`story`, `show_hn`, `ask_hn`, `comment`, `job`, `poll`, `all`), `min_points`, and `days_back` recency windows |
| **Structured Who Is Hiring** | Algolia `author_whoishiring` + `/items/{id}` | Auto-discovers the latest monthly `"Ask HN: Who is hiring?"` thread (or any month like `"December 2026"` / `"2026-12"`) and parses `company`, `location`, `isRemote`, `isOnsite`, `isHybrid`, `isVisa`, `salaryHint` (filtering out funding rounds like `$50M Series B`), `roles[]`, `emails[]` (including `[at]`/`[dot]` obfuscations), and restored untruncated `urls[]` |
| **Flattened Comment Trees** | Algolia `/items/{id}` | Depth-first (DFS) reading-order flattening with `depth`, `parentId`, `storyId`, `storyTitle`, cleaned plain `text` (stdlib `HTMLParser` restores HN-truncated `...` links), `replyCount`, and automatic deleted/dead placeholder filtering |

---

## Connect via MCP (Claude Code / Claude Desktop / Cursor)

HN-Radar implements **MCP `2025-03-26`** with full `annotations`, strict `inputSchema`, strict `outputSchema`, and dual `content` + `structuredContent` across both **Remote Streamable-HTTP** and **Local Multi-Arch Docker / Python Stdio** transports.

### Option A — Remote Zero-Key MCP (`https://r7ai.xyz/hn/api/mcp`)

```bash
claude mcp add --transport http hn-radar https://r7ai.xyz/hn/api/mcp
```

Or add to Claude Desktop / Cursor config:

```json
{
  "mcpServers": {
    "hn-radar": {
      "url": "https://r7ai.xyz/hn/api/mcp",
      "transport": "streamable-http"
    }
  }
}
```

### Option B — Local Multi-Arch Docker Stdio (`ghcr.io/r7lab/hn-radar:1.0.0`)

Runs as non-root (`10001:10001`) on `linux/amd64` and `linux/arm64` with zero API keys and no hourly rate limit:

```bash
docker run -i --rm ghcr.io/r7lab/hn-radar:1.0.0
```

Claude Desktop / Cursor MCP config:

```json
{
  "mcpServers": {
    "hn-radar-local": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "ghcr.io/r7lab/hn-radar:1.0.0"]
    }
  }
}
```

### Try Online on Glama

View the HN-Radar MCP server listing on [Glama (`R7lab/hn-radar`)](https://glama.ai/mcp/servers/R7lab/hn-radar) to:
- Browse all 3 MCP tools, schemas, and the live quality score badge.
- Test the server online before installing using [Glama MCP Inspector](https://glama.ai/mcp/inspector).

### MCP Tools

1. **`get_hn_feed_and_search`** — Browse live Firebase HN feeds (`top`, `best`, `new`, `ask`, `show`, `jobs`) or run full-text Algolia HN search filtered by `query`, `tags`, `sort_by` (`relevance` / `date`), `min_points`, `days_back`, and `limit` (`1..25`). Automatically switches between `feed` and `search` when `mode` is omitted.
2. **`extract_hn_who_is_hiring`** — Auto-discover the latest monthly `"Ask HN: Who is hiring?"` thread (or a specified `hiring_month` such as `'December 2026'` or `'2026-12'`) and extract structured engineering job leads filtered by `remote_only`, `query`, and `limit` (`1..25`).
3. **`get_hn_comment_tree`** — Fetch and flatten the recursive comment tree for any HN `item_id` (numeric ID or `news.ycombinator.com/item?id=...` URL) in DFS reading order with `max_depth` (`0..20`) and `limit` (`1..25`).

---

## CLI Usage

Zero pip packages required — run directly with Python 3.11+:

```bash
# 1. Live Hacker News top stories
python3 hn_radar.py --mode feed --feed top --limit 10
python3 hn_radar.py --mode feed --feed show --min-points 50 --json

# 2. Full-text Algolia HN search (last 30 days)
python3 hn_radar.py --mode search --query "post-quantum" --days-back 30 --sort-by date --limit 10

# 3. Extract structured remote Rust leads from the latest Who Is Hiring thread
python3 hn_radar.py --mode who_is_hiring --remote-only --query rust --limit 10 --json

# 4. Flatten a story's comment tree in DFS reading order
python3 hn_radar.py --mode item_comments --item-id 51052051 --max-depth 3 --limit 15

# 5. Run local MCP 2025-03-26 NDJSON stdio server
python3 hn_radar.py --stdio
```

Optional editable/console script install (`hn-radar` & `hn-radar-mcp`):

```bash
pip install .
```

---

## Bulk & Pay-Per-Call APIs

- **LIVE Apify Store Actor (Pay-Per-Event, up to 1,000 records/run)**: [https://apify.com/r7lab/hacker-news-intelligence-api](https://apify.com/r7lab/hacker-news-intelligence-api)
- **x402 v2 Micropayment REST (`$0.01` Base/Polygon USDC, zero signup, up to 60 items/call)**: `POST https://r7ai.xyz/mcp/v1/hacker-news` ([x402scan](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **Remote Hosted MCP & Web UI**: [https://r7ai.xyz/hn](https://r7ai.xyz/hn) (`https://r7ai.xyz/hn/api/mcp`)

---

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 R7Lab
