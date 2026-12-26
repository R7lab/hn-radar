"""Pure-stdlib Hacker News Intelligence Client (Firebase + Algolia HN APIs).

Zero external dependencies (Python 3.12+ standard library only).
Supports 4 extraction modes inside a tiny (<50 MB) memory footprint:
  1. feed          : Official Firebase HN feeds (top, best, new, ask, show, jobs)
  2. search        : Full-text Algolia HN search (relevance/date, tags, numeric/date filters, pagination)
  3. who_is_hiring : Auto-discovers latest 'Ask HN: Who is hiring?' thread & extracts structured job leads
  4. item_comments : Fetches HN item(s) via Algolia & flattens recursive comment trees in DFS reading order
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import html
from html.parser import HTMLParser
import json
import re
import time
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request
import zlib

FIREBASE_BASE = "https://hacker-news.firebaseio.com/v0"
ALGOLIA_BASE = "https://hn.algolia.com/api/v1"
HN_ITEM_URL = "https://news.ycombinator.com/item?id={item_id}"

USER_AGENT = "R7Lab-HN-Radar/1.0 (+https://r7ai.xyz/hn; https://github.com/R7lab/hn-radar)"

VALID_MODES = ("feed", "search", "who_is_hiring", "item_comments")
VALID_FEEDS = ("top", "best", "new", "ask", "show", "jobs")
VALID_TAGS = ("story", "show_hn", "ask_hn", "comment", "job", "poll", "all")
VALID_SORT_BY = ("relevance", "date")

FEED_ENDPOINTS: dict[str, str] = {
    "top": "topstories",
    "best": "beststories",
    "new": "newstories",
    "ask": "askstories",
    "show": "showstories",
    "jobs": "jobstories",
}

MIN_MAX_ITEMS = 1
MAX_MAX_ITEMS = 1000
MIN_CONCURRENCY = 1
MAX_CONCURRENCY = 25
MAX_DEPTH_LIMIT = 50
DEFAULT_HTTP_TIMEOUT_S = 15.0

RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})

# Type alias for injectable HTTP JSON getter: (url, params, timeout_s) -> decoded JSON
HttpJsonGetter = Callable[[str, dict[str, Any] | None, float], Any]

# Regexes for URLs, emails, and structured Who Is Hiring parsing.
URL_RE = re.compile(r"https?://[^\s<>\"'()\[\]{}]+", re.IGNORECASE)
EMAIL_RE = re.compile(r"\b[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b")
OBFUSCATED_EMAIL_RE = re.compile(
    r"\b([a-zA-Z0-9._%+-]+)\s*(?:\[\s*at\s*\]|\(\s*at\s*\)|\{\s*at\s*\})\s*"
    r"([a-zA-Z0-9-]+(?:\s*(?:\[\s*dot\s*\]|\(\s*dot\s*\)|\{\s*dot\s*\}|\.)\s*[a-zA-Z0-9-]+)+)\b",
    re.IGNORECASE,
)

# Salary detection (USD/EUR/GBP/JPY/CAD/AUD/CHF ranges or single values with salary semantics).
CURRENCY_SALARY_RE = re.compile(
    r"(?:(?:USD|EUR|GBP|CAD|AUD|CHF|SGD|INR)\s*)?"
    r"([$€£¥]\s*\d[\d,]*(?:\.\d+)?\s*[kKmM]?"
    r"(?:\s*(?:[-–—~]|to)\s*[$€£¥]?\s*\d[\d,]*(?:\.\d+)?\s*[kKmM]?)?"
    r"(?:\s*(?:USD|EUR|GBP|CAD|AUD|CHF|SGD|base|TC|OTE|salary|per\s+year|per\s+hour|/\s*(?:yr|year|hr|hour|mo|month)|hourly|\+\s*(?:equity|bonus|profit\s+share|options|RSUs?))*))",
    re.IGNORECASE,
)
CODE_FIRST_SALARY_RE = re.compile(
    r"\b((?:USD|EUR|GBP|CAD|AUD|CHF|SGD)\s*\d[\d,]*(?:\.\d+)?\s*[kKmM]?"
    r"(?:\s*(?:[-–—~]|to)\s*(?:USD|EUR|GBP|CAD|AUD|CHF|SGD)?\s*\d[\d,]*(?:\.\d+)?\s*[kKmM]?)?"
    r"(?:\s*(?:base|TC|OTE|per\s+year|/\s*(?:yr|year|hr|hour)|\+\s*equity))?)\b",
    re.IGNORECASE,
)
FUNDING_CONTEXT_RE = re.compile(
    r"\b(?:raised|funding|series\s+[a-z0-9]+|seed\s+round|valuation|arr|mrr|revenue|"
    r"backed|aum|gmv|billion|market\s+cap|transactions?|volume|in\s+sales|in\s+grants?|"
    r"invested|investment|capital|budget|worth)\b",
    re.IGNORECASE,
)

# Work-mode & visa patterns.
REMOTE_POS_RE = re.compile(r"\b(?:remote|wfh|work\s+from\s+home|distributed|anywhere)\b", re.IGNORECASE)
REMOTE_BODY_STRONG_RE = re.compile(
    r"\b(?:remote[\s-]?(?:ok|friendly|first|only|possible|available|eligible|welcome|work|position|role|team)|"
    r"(?:open\s+to|some|fully|100%|mostly|partially)\s+remote|work\s+(?:from\s+home|remotely)|wfh)\b",
    re.IGNORECASE,
)
REMOTE_NEG_RE = re.compile(
    r"\b(?:not\s+(?:a\s+|offering\s+)?remote|no\s+remote|non[\s-]?remote|"
    r"(?:do\s+not|don't|cannot|can't)\s+(?:offer|support|allow)\s+remote|"
    r"on[\s-]?site\s+only|in[\s-]?person\s+only|in[\s-]?office\s+only|"
    r"not\s+open\s+to\s+remote|cannot\s+be\s+remote)\b",
    re.IGNORECASE,
)
HYBRID_POS_RE = re.compile(r"\bhybrid\b", re.IGNORECASE)
HYBRID_NEG_RE = re.compile(r"\b(?:not|no)\s+hybrid\b", re.IGNORECASE)
ONSITE_POS_RE = re.compile(
    r"\b(?:on[\s-]?site|in[\s-]?person|in[\s-]?office|hybrid)\b",
    re.IGNORECASE,
)
ONSITE_NEG_RE = re.compile(
    r"\b(?:no\s+on[\s-]?site|not\s+on[\s-]?site|100%\s+remote|fully\s+remote|remote[\s-]?only)\b",
    re.IGNORECASE,
)
VISA_POS_RE = re.compile(
    r"\b(?:visa(?:\s+sponsor\w*)?|h[\s-]?1b|o[\s-]?1|tn\s+visa|e[\s-]?3\s+visa|"
    r"work\s+permit\s+sponsor\w*|sponsor\w*\s+(?:work\s+)?visas?)\b",
    re.IGNORECASE,
)
VISA_NEG_RE = re.compile(
    r"\b(?:(?:no|not|cannot|can't|unable\s+to|don't|do\s+not|without)\s+"
    r"(?:offer(?:ing)?\s+|provid(?:e|ing)?\s+|support(?:ing)?\s+|sponsor(?:ing)?\s+)?"
    r"(?:work\s+)?(?:visa|visas|sponsorship|h[\s-]?1b)|"
    r"visa\s+sponsorship\s+(?:is\s+)?not\s+(?:available|offered|provided)|"
    r"no\s+visa|no\s+sponsorship|u\.?s\.?\s+person\s+required|"
    r"must\s+be\s+(?:legally\s+)?authorized\s+to\s+work)\b",
    re.IGNORECASE,
)

# Header segment classification cues for Who Is Hiring.
EMPLOYMENT_ONLY_RE = re.compile(
    r"^(?:full[\s-]?time|part[\s-]?time|contract(?:or)?|freelance|interns?|internships?|"
    r"ft|pt|equity|salary|hourly|permanent|temporary|starting\s+.*|\d+-\d+\s*h(?:rs?|ours?)?/(?:wk|week))$",
    re.IGNORECASE,
)
WORKMODE_ONLY_RE = re.compile(
    r"^(?:remote|on[\s-]?site|hybrid|in[\s-]?person|visa|relocation|visa\s*\+?\s*relocation|"
    r"remote\s*/\s*hybrid|hybrid\s*/\s*remote|remote\s+or\s+on[\s-]?site|on[\s-]?site\s+or\s+remote)$",
    re.IGNORECASE,
)
ROLE_KEYWORD_RE = re.compile(
    r"\b(?:engineer\w*|developer\w*|architect\w*|lead|manager|director|head\s+of|"
    r"scientist\w*|researcher\w*|designer\w*|sre|devops|devsecops|mlops|infra(?:structure)?|"
    r"product|pm|founder|founding|cto|vp|staff|senior|sr\.?|principal|junior|jr\.?|intern\w*|"
    r"analyst\w*|qa|quality\s+assurance|security|cryptograph\w*|ml|ai|llm|agentic|"
    r"backend|back[\s-]?end|frontend|front[\s-]?end|full[\s-]?stack|mobile|ios|android|"
    r"data|platform|systems?|hardware|firmware|embedded|robotics?|kernel|compiler|"
    r"sales|account\s+executive|solutions?|forward\s+deployed|growth|marketing|"
    r"operations?|recruiter|multiple\s+roles?|various\s+roles?|many\s+roles?|"
    r"software|tech\s+lead|programmer|specialist\w*|generalist\w*|swe|mle)\b",
    re.IGNORECASE,
)
LOCATION_KEYWORD_RE = re.compile(
    r"\b(?:san\s+francisco|sf|bay\s+area|silicon\s+valley|palo\s+alto|mountain\s+view|oakland|"
    r"new\s+york|nyc|manhattan|brooklyn|boston|cambridge|seattle|austin|los\s+angeles|la|"
    r"chicago|denver|boulder|miami|atlanta|washington\s*,?\s*d\.?c\.?|dc|philadelphia|"
    r"san\s+diego|portland|dallas|houston|minneapolis|detroit|pittsburgh|raleigh|durham|"
    r"salt\s+lake|dayton|fort\s+myers|cape\s+coral|"
    r"london|berlin|munich|paris|amsterdam|zurich|zürich|dublin|stockholm|madrid|barcelona|"
    r"lisbon|warsaw|prague|vienna|milan|oslo|helsinki|copenhagen|brussels|edinburgh|"
    r"toronto|vancouver|montreal|montréal|waterloo|ottawa|calgary|"
    r"tokyo|singapore|sydney|melbourne|brisbane|auckland|seoul|taipei|bangalore|bengaluru|"
    r"hyderabad|mumbai|delhi|tel\s+aviv|dubai|são\s+paulo|mexico\s+city|"
    r"usa|u\.s\.a?\.?|united\s+states|united\s+kingdom|uk|eu|europe|emea|amer|apac|latam|"
    r"canada|germany|france|japan|australia|netherlands|switzerland|ireland|spain|sweden|"
    r"poland|brazil|india|israel|worldwide|global|anywhere|east\s+coast|west\s+coast|"
    r"time\s*zones?|est|pst|cet|gmt|utc)\b",
    re.IGNORECASE,
)
CITY_STATE_RE = re.compile(
    r"\b[A-Z][a-zA-Z.\- ]{1,24},\s*(?:AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|"
    r"MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC|"
    r"AB|BC|MB|NB|NL|NS|ON|PE|QC|SK|UK|US|USA|EU|CA|DE|FR|JP|AU|NL|CH|SG|IN|IE|ES|SE|PL|BR)\b"
)

MONTH_MAP: dict[str, str] = {
    "01": "january",
    "1": "january",
    "jan": "january",
    "january": "january",
    "02": "february",
    "2": "february",
    "feb": "february",
    "february": "february",
    "03": "march",
    "3": "march",
    "mar": "march",
    "march": "march",
    "04": "april",
    "4": "april",
    "apr": "april",
    "april": "april",
    "05": "may",
    "5": "may",
    "may": "may",
    "06": "june",
    "6": "june",
    "jun": "june",
    "june": "june",
    "07": "july",
    "7": "july",
    "jul": "july",
    "july": "july",
    "08": "august",
    "8": "august",
    "aug": "august",
    "august": "august",
    "09": "september",
    "9": "september",
    "sep": "september",
    "sept": "september",
    "september": "september",
    "10": "october",
    "10 ": "october",
    "oct": "october",
    "october": "october",
    "11": "november",
    "nov": "november",
    "november": "november",
    "12": "december",
    "dec": "december",
    "december": "december",
}


class _HNTextParser(HTMLParser):
    """Stdlib HTMLParser converting HN HTML bodies to clean text while restoring truncated URLs."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._in_anchor = False
        self._anchor_href = ""
        self._anchor_buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t == "a":
            if self._in_anchor:
                self._flush_anchor()
            href = ""
            for k, v in attrs:
                if k.lower() == "href" and v:
                    href = v.strip()
                    break
            self._in_anchor = True
            self._anchor_href = href
            self._anchor_buf = []
        elif t == "br":
            if self._in_anchor:
                self._anchor_buf.append("\n")
            else:
                self._parts.append("\n")
        elif t == "p":
            if self._in_anchor:
                self._flush_anchor()
            self._parts.append("\n\n")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t == "br":
            if self._in_anchor:
                self._anchor_buf.append("\n")
            else:
                self._parts.append("\n")
        elif t == "p":
            if self._in_anchor:
                self._flush_anchor()
            self._parts.append("\n\n")

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "a" and self._in_anchor:
            self._flush_anchor()

    def handle_data(self, data: str) -> None:
        if self._in_anchor:
            self._anchor_buf.append(data)
        else:
            self._parts.append(data)

    def _flush_anchor(self) -> None:
        label = "".join(self._anchor_buf)
        href = html.unescape(self._anchor_href).strip()
        if href:
            if href.lower().startswith("mailto:"):
                if not label.strip():
                    self._parts.append(href[7:])
                else:
                    self._parts.append(label)
            elif (
                label.endswith("...")
                or label.endswith("…")
                or label.strip().startswith(("http://", "https://"))
                or not label.strip()
            ):
                self._parts.append(href)
            else:
                self._parts.append(label)
        else:
            self._parts.append(label)
        self._in_anchor = False
        self._anchor_href = ""
        self._anchor_buf = []

    def get_text(self) -> str:
        if self._in_anchor:
            self._flush_anchor()
        return "".join(self._parts)


class _AnchorHrefExtractor(HTMLParser):
    """Stdlib HTMLParser extracting all <a href=...> targets."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "a":
            for k, v in attrs:
                if k.lower() == "href" and v:
                    self.hrefs.append(v)
                    break


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def unix_to_iso(ts: int | float | None) -> str | None:
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError):
        return None


def extract_domain(url: str | None) -> str | None:
    if not url:
        return None
    try:
        parsed = urllib.parse.urlparse(url.strip())
        host = (parsed.hostname or "").lower()
        if host.startswith("www."):
            host = host[4:]
        return host or None
    except Exception:
        return None


def parse_item_id(raw: Any) -> int | None:
    """Parse an HN numeric item ID from int, numeric string, or news.ycombinator.com URL."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if raw > 0 else None
    text = str(raw).strip()
    if not text:
        return None
    if text.isdigit():
        val = int(text)
        return val if val > 0 else None
    if "ycombinator.com" in text or "id=" in text:
        parsed = urllib.parse.urlparse(text if "://" in text else f"https://{text}")
        qs = urllib.parse.parse_qs(parsed.query)
        id_vals = qs.get("id")
        if id_vals and id_vals[0].strip().isdigit():
            val = int(id_vals[0].strip())
            return val if val > 0 else None
    match = re.search(r"(?:\bid=|/items?/)(\d+)\b", text)
    if match:
        val = int(match.group(1))
        return val if val > 0 else None
    return None


def classify_story_type(title: str | None, item_type: str | None = None, tags: list[str] | None = None) -> str:
    """Classify HN item into show_hn, ask_hn, launch_hn, tell_hn, job, poll, comment, or story."""
    tag_set = set(tags or [])
    if item_type == "comment" or "comment" in tag_set:
        return "comment"
    if item_type == "job" or "job" in tag_set:
        return "job"
    if item_type == "poll" or "poll" in tag_set:
        return "poll"
    t_low = (title or "").strip().lower()
    if "show_hn" in tag_set or t_low.startswith("show hn:"):
        return "show_hn"
    if "ask_hn" in tag_set or t_low.startswith("ask hn:"):
        return "ask_hn"
    if t_low.startswith("launch hn:"):
        return "launch_hn"
    if t_low.startswith("tell hn:"):
        return "tell_hn"
    return item_type or "story"


def html_to_clean_text(raw_html: str | None) -> str | None:
    """Convert HN HTML comment/story body into clean plain text while restoring truncated URLs."""
    if not raw_html:
        return None
    parser = _HNTextParser()
    parser.feed(raw_html)
    parser.close()

    raw_text = html.unescape(parser.get_text())
    raw_text = raw_text.replace("\r\n", "\n").replace("\r", "\n")

    paragraphs: list[str] = []
    for block in re.split(r"\n{2,}", raw_text):
        lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in block.split("\n")]
        cleaned_block = "\n".join(ln for ln in lines if ln)
        if cleaned_block:
            paragraphs.append(cleaned_block)

    result = "\n\n".join(paragraphs).strip()
    return result or None


def _clean_url_token(url: str) -> str:
    return url.rstrip(".,;:!?)]}>\"'")


def extract_urls_from_html(raw_html: str | None, clean_text: str | None = None) -> list[str]:
    """Extract deduplicated HTTP(S) URLs from both <a href> tags and plain text."""
    seen: set[str] = set()
    urls: list[str] = []

    def _add(candidate: str) -> None:
        cleaned = _clean_url_token(html.unescape(candidate).strip())
        if not cleaned.lower().startswith(("http://", "https://")):
            return
        if cleaned not in seen:
            seen.add(cleaned)
            urls.append(cleaned)

    if raw_html:
        extractor = _AnchorHrefExtractor()
        extractor.feed(raw_html)
        extractor.close()
        for href in extractor.hrefs:
            _add(href)

    if clean_text:
        for match in URL_RE.findall(clean_text):
            _add(match)

    return urls


def extract_emails(raw_html: str | None, clean_text: str | None = None) -> list[str]:
    """Extract deduplicated contact emails, including mailto: links and [at]/[dot] obfuscations."""
    seen: set[str] = set()
    emails: list[str] = []

    def _add(email: str) -> None:
        norm = email.strip().strip(".,;:!?()[]<>\"'").lower()
        if "@" not in norm or "." not in norm.split("@", 1)[1]:
            return
        if norm not in seen:
            seen.add(norm)
            emails.append(norm)

    if raw_html:
        extractor = _AnchorHrefExtractor()
        extractor.feed(raw_html)
        extractor.close()
        for href in extractor.hrefs:
            clean_href = html.unescape(href).strip()
            if clean_href.lower().startswith("mailto:"):
                _add(clean_href[7:].split("?", 1)[0])

    text_source = clean_text or html_to_clean_text(raw_html) or ""
    for match in EMAIL_RE.findall(text_source):
        _add(match)

    for user_part, domain_part in OBFUSCATED_EMAIL_RE.findall(text_source):
        norm_domain = re.sub(
            r"\s*(?:\[\s*dot\s*\]|\(\s*dot\s*\)|\{\s*dot\s*\})\s*",
            ".",
            domain_part,
            flags=re.IGNORECASE,
        )
        norm_domain = re.sub(r"\s+", "", norm_domain)
        if "." in norm_domain:
            _add(f"{user_part}@{norm_domain}")

    return emails


def _is_valid_salary_match(match_text: str, full_text: str, start: int, end: int) -> bool:
    """Filter out startup funding numbers ($50M Series B, $1B ARR) from real salary hints."""
    snippet = full_text[max(0, start - 35) : min(len(full_text), end + 45)]
    if FUNDING_CONTEXT_RE.search(snippet):
        if not re.search(r"\b(?:salary|comp(?:ensation)?|pay|base|tc|ote)\b", snippet, re.IGNORECASE):
            return False

    nums = re.findall(r"([$€£¥])?\s*(\d[\d,]*(?:\.\d+)?)\s*([kKmMbB])?", match_text)
    if not nums:
        return False
    currencies = {c for c, _, _ in nums if c}
    suffixes = {s.lower() for _, _, s in nums if s}
    values: list[float] = []
    for _, num_str, _ in nums:
        try:
            values.append(float(num_str.replace(",", "")))
        except ValueError:
            continue
    if not values:
        return False
    max_val = max(values)
    if "b" in suffixes:
        return False
    if "m" in suffixes:
        if "¥" in currencies or re.search(
            r"\b(?:salary|per\s+year|/\s*yr|/\s*year|jpy|krw|inr)\b", snippet, re.IGNORECASE
        ):
            return True
        return False
    if "k" in suffixes:
        return 15 <= max_val <= 999
    if max_val >= 10000:
        return max_val <= 999_999
    if 15 <= max_val <= 500 and re.search(
        r"(?:/\s*(?:hr|hour|h)\b|\bhourly\b|\bper\s+hour\b)", snippet, re.IGNORECASE
    ):
        return True
    return False


def extract_salary_hint(header_text: str, full_text: str) -> str | None:
    """Extract the cleanest salary/compensation hint, prioritizing the header line."""
    for source in (header_text, full_text):
        if not source:
            continue
        for regex in (CURRENCY_SALARY_RE, CODE_FIRST_SALARY_RE):
            for match in regex.finditer(source):
                candidate = re.sub(r"\s+", " ", match.group(1)).strip(" |,;:-")
                if _is_valid_salary_match(candidate, source, match.start(), match.end()):
                    return candidate
    return None


def _detect_remote(header_text: str, full_text: str) -> bool:
    if header_text and REMOTE_POS_RE.search(header_text):
        neg_spans = [m.span() for m in REMOTE_NEG_RE.finditer(header_text)]
        for pos in REMOTE_POS_RE.finditer(header_text):
            p_start, p_end = pos.span()
            if not any(ns - 2 <= p_start and p_end <= ne + 2 for ns, ne in neg_spans):
                return True
        return False

    header_onsite_only = bool(
        header_text and ONSITE_POS_RE.search(header_text) and not HYBRID_POS_RE.search(header_text)
    )
    body_regex = REMOTE_BODY_STRONG_RE if header_onsite_only else REMOTE_POS_RE
    if full_text and body_regex.search(full_text):
        neg_spans = [m.span() for m in REMOTE_NEG_RE.finditer(full_text)]
        for pos in body_regex.finditer(full_text):
            p_start, p_end = pos.span()
            if not any(ns - 2 <= p_start and p_end <= ne + 2 for ns, ne in neg_spans):
                return True
    return False


def _detect_hybrid(header_text: str, full_text: str) -> bool:
    for text in (header_text, full_text):
        if not text:
            continue
        if HYBRID_POS_RE.search(text):
            neg_spans = [m.span() for m in HYBRID_NEG_RE.finditer(text)]
            for pos in HYBRID_POS_RE.finditer(text):
                p_start, p_end = pos.span()
                if not any(ns - 2 <= p_start and p_end <= ne + 2 for ns, ne in neg_spans):
                    return True
    return False


def _detect_onsite(
    header_text: str,
    full_text: str,
    is_remote: bool,
    is_hybrid: bool,
    location: str | None,
) -> bool:
    if is_hybrid:
        return True
    for text in (header_text, full_text):
        if not text:
            continue
        if ONSITE_POS_RE.search(text):
            neg_spans = [m.span() for m in ONSITE_NEG_RE.finditer(text)]
            for pos in ONSITE_POS_RE.finditer(text):
                p_start, p_end = pos.span()
                if not any(ns - 2 <= p_start and p_end <= ne + 2 for ns, ne in neg_spans):
                    return True
    if not is_remote and location:
        low_loc = location.lower()
        if not any(tok in low_loc for tok in ("remote", "worldwide", "global", "anywhere")):
            return True
    return False


def _detect_visa(header_text: str, full_text: str) -> bool:
    for text in (header_text, full_text):
        if not text:
            continue
        if VISA_NEG_RE.search(text):
            return False
        if VISA_POS_RE.search(text):
            return True
    return False


def _strip_prose_tail(segment: str) -> str:
    """Trim accidental body prose stuck onto the last pipe-delimited header segment."""
    seg = segment.strip()
    if not seg:
        return ""
    if re.match(r"^https?://", seg, re.IGNORECASE):
        return seg.split()[0]
    url_match = URL_RE.search(seg)
    if url_match:
        before = seg[: url_match.start()].strip(" |-–—•:")
        return before
    ft_match = re.match(r"^(Full[\s-]?time|Part[\s-]?time|Contract)\s+[A-Z].{25,}$", seg, re.IGNORECASE)
    if ft_match:
        return ft_match.group(1)
    if len(seg) > 90:
        sent = re.split(r"(?<=[.!?])\s+(?=[A-Z])", seg, maxsplit=1)[0]
        if len(sent) < len(seg):
            return sent.strip()
    return seg


def _clean_location_segment(seg: str) -> str:
    cleaned = URL_RE.sub("", seg).strip()
    cleaned = re.sub(
        r"\(\s*(?:on[\s-]?site|hybrid|full[\s-]?time|visa)\s*\)",
        "",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(r"\b(?:on[\s-]?site|hybrid|full[\s-]?time|visa)\b", "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"[-–—/]\s*$", "", cleaned).strip(" ,;-–—/")
    if cleaned.startswith("(") and cleaned.endswith(")") and cleaned.count("(") == 1 and cleaned.count(")") == 1:
        cleaned = cleaned[1:-1].strip()
    cleaned = re.sub(r"\s{2,}", " ", cleaned)
    return cleaned.strip()


def _split_roles(segment: str) -> list[str]:
    """Split a role header segment into clean individual role titles."""
    cleaned = URL_RE.sub("", segment).strip(" *•-–—|")
    if not cleaned:
        return []
    parts = re.split(r"\s*(?:,|&|\band\b|;)\s*", cleaned)
    roles: list[str] = []
    seen: set[str] = set()
    for part in parts:
        item = part.strip(" *•-–—|.")
        if not item or len(item) < 2 or len(item) > 90:
            continue
        if EMPLOYMENT_ONLY_RE.match(item) or WORKMODE_ONLY_RE.match(item):
            continue
        if re.match(r"^(?:making|building|helping|creating|we\s+are|we're)\s+", item, re.IGNORECASE):
            continue
        key = item.lower()
        if key not in seen:
            seen.add(key)
            roles.append(item)
    return roles


def parse_who_is_hiring_comment(
    comment: dict[str, Any],
    thread_id: int,
    thread_title: str,
    scraped_at: str,
) -> dict[str, Any] | None:
    """Parse a top-level 'Ask HN: Who is hiring?' comment into a structured job lead."""
    raw_html = comment.get("text")
    clean_text = html_to_clean_text(raw_html)
    if not clean_text:
        return None

    comment_id = int(comment.get("id") or 0)
    author = comment.get("author")
    created_at = comment.get("created_at") or unix_to_iso(comment.get("created_at_i"))
    children = [c for c in (comment.get("children") or []) if c.get("text") or c.get("author")]

    first_para = clean_text.split("\n\n", 1)[0].strip()
    header_line = first_para.split("\n", 1)[0].strip()
    header_clean = header_line.strip("*_ ").strip()

    company: str | None = None
    extra_segments: list[str] = []

    if "|" in header_clean:
        raw_parts = [p.strip() for p in header_clean.split("|") if p.strip()]
    elif " • " in header_clean:
        raw_parts = [p.strip() for p in header_clean.split(" • ") if p.strip()]
    elif " — " in header_clean:
        raw_parts = [p.strip() for p in header_clean.split(" — ") if p.strip()]
    else:
        raw_parts = [header_clean]

    if raw_parts:
        first_seg = raw_parts[0].strip("*_ ").strip()
        hiring_colon = re.match(r"^(.+?)\s+is\s+hiring\s*[:\-–—]\s*(.+)$", first_seg, re.IGNORECASE)
        if hiring_colon:
            company = hiring_colon.group(1).strip()
            extra_segments.append(hiring_colon.group(2).strip())
        else:
            comp_no_url = URL_RE.sub("", first_seg)
            comp_no_url = re.sub(r"\(\s*\)", "", comp_no_url).strip(" -–—:,")
            if comp_no_url and len(comp_no_url) <= 90:
                company = comp_no_url
            elif first_seg:
                company = first_seg[:90].strip()
        extra_segments.extend(raw_parts[1:])

    segments = [_strip_prose_tail(s) for s in extra_segments]
    segments = [s for s in segments if s]

    roles: list[str] = []
    role_seen: set[str] = set()
    locations: list[str] = []
    loc_seen: set[str] = set()
    remote_location_fallback: str | None = None

    for seg in segments:
        if URL_RE.fullmatch(seg):
            continue
        if EMPLOYMENT_ONLY_RE.match(seg):
            continue
        if CURRENCY_SALARY_RE.search(seg) or CODE_FIRST_SALARY_RE.search(seg):
            stripped_sal = CURRENCY_SALARY_RE.sub("", seg)
            stripped_sal = CODE_FIRST_SALARY_RE.sub("", stripped_sal)
            stripped_sal = re.sub(
                r"\b(?:salary|comp(?:ensation)?|base|equity|tc|ote|\+|to|per|year)\b",
                "",
                stripped_sal,
                flags=re.IGNORECASE,
            )
            if len(re.sub(r"[^a-zA-Z]", "", stripped_sal)) < 4:
                continue

        if WORKMODE_ONLY_RE.match(seg):
            continue

        if re.match(r"^remote\b", seg, re.IGNORECASE):
            if "(" in seg or any(ch.isalpha() for ch in seg[6:]):
                if not remote_location_fallback:
                    remote_location_fallback = re.sub(r"^remote\b", "Remote", seg, flags=re.IGNORECASE).strip()
            continue

        is_loc_cue = bool(LOCATION_KEYWORD_RE.search(seg) or CITY_STATE_RE.search(seg))
        is_role_cue = bool(ROLE_KEYWORD_RE.search(seg))

        if is_loc_cue and not is_role_cue:
            loc_clean = _clean_location_segment(seg)
            if loc_clean and loc_clean.lower() not in loc_seen:
                loc_seen.add(loc_clean.lower())
                locations.append(loc_clean)
        elif is_role_cue and not is_loc_cue:
            for r in _split_roles(seg):
                if r.lower() not in role_seen:
                    role_seen.add(r.lower())
                    roles.append(r)
        elif is_role_cue and is_loc_cue:
            if re.search(
                r"\b(?:engineer|developer|architect|manager|lead|scientist|designer|intern|sre|sales|roles?)\b",
                seg,
                re.IGNORECASE,
            ):
                for r in _split_roles(seg):
                    if r.lower() not in role_seen:
                        role_seen.add(r.lower())
                        roles.append(r)
            else:
                loc_clean = _clean_location_segment(seg)
                if loc_clean and loc_clean.lower() not in loc_seen:
                    loc_seen.add(loc_clean.lower())
                    locations.append(loc_clean)

    location_str: str | None = None
    if locations:
        location_str = " | ".join(locations)
    elif remote_location_fallback:
        location_str = remote_location_fallback

    is_remote = _detect_remote(header_clean, clean_text)
    is_hybrid = _detect_hybrid(header_clean, clean_text)
    is_onsite = _detect_onsite(header_clean, clean_text, is_remote, is_hybrid, location_str)
    is_visa = _detect_visa(header_clean, clean_text)
    salary_hint = extract_salary_hint(header_clean, clean_text)
    urls = extract_urls_from_html(raw_html, clean_text)
    emails = extract_emails(raw_html, clean_text)

    return {
        "recordType": "hiring_post",
        "mode": "who_is_hiring",
        "id": comment_id,
        "threadId": thread_id,
        "threadTitle": thread_title,
        "company": company,
        "location": location_str,
        "isRemote": is_remote,
        "isOnsite": is_onsite,
        "isHybrid": is_hybrid,
        "isVisa": is_visa,
        "salaryHint": salary_hint,
        "roles": roles,
        "urls": urls,
        "emails": emails,
        "author": author,
        "createdAt": created_at,
        "replyCount": len(children),
        "commentUrl": HN_ITEM_URL.format(item_id=comment_id),
        "rawText": clean_text,
        "scrapedAt": scraped_at,
    }


def _match_hiring_month(title: str, hiring_month: str) -> bool:
    """Flexibly match 'December 2026', 'Dec 2026', or '2026-12' against an HN thread title."""
    target = hiring_month.strip().lower()
    if not target:
        return True
    title_low = title.lower()
    if target in title_low:
        return True
    ym = re.match(r"^(\d{4})[-/](\d{1,2})$", target)
    if ym:
        year, m = ym.group(1), ym.group(2)
        m_name = MONTH_MAP.get(m, "")
        return bool(m_name and m_name in title_low and year in title_low)
    my = re.match(r"^([a-z]+|\d{1,2})\s+(\d{4})$", target)
    if my:
        m_tok, year = my.group(1), my.group(2)
        m_name = MONTH_MAP.get(m_tok, m_tok)
        return m_name in title_low and year in title_low
    return False


def _normalize_firebase_story(
    item: dict[str, Any],
    feed: str,
    rank: int,
    scraped_at: str,
) -> dict[str, Any]:
    item_id = int(item["id"])
    title = item.get("title")
    url = item.get("url")
    item_type = item.get("type") or "story"
    story_type = classify_story_type(title, item_type=item_type)
    record_type = "job" if item_type == "job" else ("poll" if item_type == "poll" else "story")
    created_unix = item.get("time")

    return {
        "recordType": record_type,
        "mode": "feed",
        "feed": feed,
        "rank": rank,
        "id": item_id,
        "title": title,
        "url": url,
        "domain": extract_domain(url),
        "author": item.get("by"),
        "points": int(item.get("score") or 0),
        "numComments": int(item.get("descendants") or 0),
        "createdAt": unix_to_iso(created_unix),
        "createdAtUnix": created_unix,
        "hnUrl": HN_ITEM_URL.format(item_id=item_id),
        "text": html_to_clean_text(item.get("text")),
        "storyType": story_type,
        "scrapedAt": scraped_at,
    }


def _normalize_algolia_hit(hit: dict[str, Any], scraped_at: str) -> dict[str, Any]:
    item_id = int(hit["objectID"])
    tags = hit.get("_tags") or []
    is_comment = "comment" in tags
    title = hit.get("title") or hit.get("story_title")
    url = hit.get("url") or hit.get("story_url")
    raw_body = hit.get("comment_text") if is_comment else hit.get("story_text")
    story_type = classify_story_type(title, tags=tags)
    record_type = "comment" if is_comment else ("job" if "job" in tags else ("poll" if "poll" in tags else "story"))

    points_raw = hit.get("points")
    comments_raw = hit.get("num_comments")

    return {
        "recordType": record_type,
        "mode": "search",
        "id": item_id,
        "title": title,
        "url": url,
        "domain": extract_domain(url),
        "author": hit.get("author"),
        "points": int(points_raw) if points_raw is not None else None,
        "numComments": int(comments_raw) if comments_raw is not None else None,
        "createdAt": hit.get("created_at") or unix_to_iso(hit.get("created_at_i")),
        "createdAtUnix": hit.get("created_at_i"),
        "hnUrl": HN_ITEM_URL.format(item_id=item_id),
        "text": html_to_clean_text(raw_body),
        "storyType": story_type,
        "storyId": hit.get("story_id"),
        "parentId": hit.get("parent_id"),
        "tags": tags,
        "scrapedAt": scraped_at,
    }


def flatten_comment_tree(
    root_item: dict[str, Any],
    max_depth: int,
    max_items: int,
    scraped_at: str,
) -> list[dict[str, Any]]:
    """Flatten a recursive Algolia HN item comment tree in DFS reading order."""
    story_id = int(root_item.get("story_id") or root_item.get("id") or 0)
    story_title = root_item.get("title")
    root_id = int(root_item.get("id") or 0)

    records: list[dict[str, Any]] = []

    def _walk(nodes: list[dict[str, Any]], depth: int, fallback_parent_id: int) -> None:
        if depth > max_depth or len(records) >= max_items:
            return
        for node in nodes:
            if len(records) >= max_items:
                return
            children = node.get("children") or []
            raw_html = node.get("text")
            author = node.get("author")
            node_id = node.get("id")

            if not raw_html and not author:
                if children and depth < max_depth:
                    _walk(children, depth + 1, int(node_id or fallback_parent_id))
                continue

            if node_id is None:
                continue
            cid = int(node_id)
            valid_replies = sum(1 for c in children if c.get("text") or c.get("author"))
            points_raw = node.get("points")

            records.append(
                {
                    "recordType": "comment",
                    "mode": "item_comments",
                    "id": cid,
                    "storyId": story_id or cid,
                    "storyTitle": story_title,
                    "parentId": int(node.get("parent_id") or fallback_parent_id),
                    "depth": depth,
                    "author": author,
                    "createdAt": node.get("created_at") or unix_to_iso(node.get("created_at_i")),
                    "createdAtUnix": node.get("created_at_i"),
                    "text": html_to_clean_text(raw_html),
                    "points": int(points_raw) if points_raw is not None else None,
                    "replyCount": valid_replies,
                    "commentUrl": HN_ITEM_URL.format(item_id=cid),
                    "scrapedAt": scraped_at,
                }
            )

            if children and depth < max_depth and len(records) < max_items:
                _walk(children, depth + 1, cid)

    _walk(root_item.get("children") or [], 0, root_id)
    return records


def default_http_get_json(
    url: str,
    params: dict[str, Any] | None = None,
    timeout_s: float = DEFAULT_HTTP_TIMEOUT_S,
    retries: int = 3,
) -> Any:
    """Pure-stdlib HTTP JSON GET with gzip/deflate support and retry backoff."""
    full_url = url
    if params:
        encoded = urllib.parse.urlencode(params)
        sep = "&" if "?" in url else "?"
        full_url = f"{url}{sep}{encoded}"

    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
        "Accept-Encoding": "gzip, deflate",
    }

    last_exc: Exception | None = None
    for attempt in range(retries):
        req = urllib.request.Request(full_url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                raw_bytes = resp.read()
                encoding = (resp.headers.get("Content-Encoding") or "").lower()
                if "gzip" in encoding:
                    raw_bytes = gzip.decompress(raw_bytes)
                elif "deflate" in encoding:
                    try:
                        raw_bytes = zlib.decompress(raw_bytes)
                    except zlib.error:
                        raw_bytes = zlib.decompress(raw_bytes, -zlib.MAX_WBITS)
                return json.loads(raw_bytes.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last_exc = exc
            if exc.code in RETRYABLE_STATUSES and attempt + 1 < retries:
                time.sleep(0.4 * (2**attempt))
                continue
            raise
        except TimeoutError as exc:
            last_exc = exc
            if attempt + 1 < retries:
                time.sleep(0.4 * (2**attempt))
                continue
            raise
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                last_exc = TimeoutError(f"Request timed out for {full_url}")
            else:
                last_exc = exc
            if attempt + 1 < retries:
                time.sleep(0.4 * (2**attempt))
                continue
            raise last_exc from exc
    assert last_exc is not None
    raise last_exc


def _check_deadline(deadline: float | None) -> float:
    if deadline is None:
        return DEFAULT_HTTP_TIMEOUT_S
    remaining = deadline - time.monotonic()
    if remaining <= 0.05:
        raise TimeoutError("Hacker News API call timed out.")
    return min(DEFAULT_HTTP_TIMEOUT_S, remaining)


def scrape_feed(
    *,
    feed: str = "top",
    min_points: int = 0,
    min_comments: int = 0,
    max_items: int = 30,
    concurrency: int = 10,
    http_get_json: HttpJsonGetter = default_http_get_json,
    deadline: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    endpoint = FEED_ENDPOINTS[feed]
    ids_data = http_get_json(f"{FIREBASE_BASE}/{endpoint}.json", None, _check_deadline(deadline))
    if not isinstance(ids_data, list):
        return [], {"feed": feed, "feedTotalIds": 0, "fetchedItems": 0}

    scraped_at = utc_now_iso()

    def _fetch_one(item_id: int) -> dict[str, Any] | None:
        try:
            rem = _check_deadline(deadline)
            data = http_get_json(f"{FIREBASE_BASE}/item/{item_id}.json", None, rem)
            return data if isinstance(data, dict) else None
        except TimeoutError:
            raise
        except Exception:
            return None

    records: list[dict[str, Any]] = []
    fetched = 0
    cursor = 0
    total_ids = len(ids_data)
    batch_size = max(concurrency * 2, min(max_items, 40))

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        while cursor < total_ids and len(records) < max_items:
            _check_deadline(deadline)
            needed = max_items - len(records)
            window = needed if (min_points == 0 and min_comments == 0) else max(needed * 2, batch_size)
            window = min(window, 60, total_ids - cursor)
            chunk_ids = [int(i) for i in ids_data[cursor : cursor + window]]
            raw_items = list(pool.map(_fetch_one, chunk_ids))
            fetched += len(chunk_ids)

            for offset, item in enumerate(raw_items):
                rank = cursor + offset + 1
                if not item or item.get("deleted") or item.get("dead"):
                    continue
                pts = int(item.get("score") or 0)
                comms = int(item.get("descendants") or 0)
                if min_points > 0 and pts < min_points:
                    continue
                if min_comments > 0 and comms < min_comments:
                    continue
                records.append(_normalize_firebase_story(item, feed=feed, rank=rank, scraped_at=scraped_at))
                if len(records) >= max_items:
                    break

            cursor += window

    return records, {"feed": feed, "feedTotalIds": total_ids, "fetchedItems": fetched}


def scrape_search(
    *,
    query: str = "",
    tags: str = "story",
    sort_by: str = "relevance",
    author: str = "",
    min_points: int = 0,
    min_comments: int = 0,
    days_back: int = 0,
    max_items: int = 30,
    http_get_json: HttpJsonGetter = default_http_get_json,
    deadline: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    endpoint = "search_by_date" if sort_by == "date" else "search"
    url = f"{ALGOLIA_BASE}/{endpoint}"

    tag_parts: list[str] = []
    if tags and tags != "all":
        tag_parts.append(tags)
    if author.strip():
        tag_parts.append(f"author_{author.strip()}")

    numeric_filters: list[str] = []
    if min_points > 0:
        numeric_filters.append(f"points>={min_points}")
    if min_comments > 0:
        numeric_filters.append(f"num_comments>={min_comments}")
    if days_back > 0:
        cutoff = int(time.time()) - days_back * 86400
        numeric_filters.append(f"created_at_i>={cutoff}")

    scraped_at = utc_now_iso()
    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    page = 0
    pages_fetched = 0
    total_hits = 0
    per_page = min(100, max(20, max_items))

    while len(records) < max_items:
        params: dict[str, Any] = {
            "query": query,
            "page": page,
            "hitsPerPage": per_page,
        }
        if tag_parts:
            params["tags"] = ",".join(tag_parts)
        if numeric_filters:
            params["numericFilters"] = ",".join(numeric_filters)

        payload = http_get_json(url, params, _check_deadline(deadline))
        pages_fetched += 1
        total_hits = int(payload.get("nbHits") or 0)
        nb_pages = int(payload.get("nbPages") or 0)
        hits = payload.get("hits") or []
        if not hits:
            break

        for hit in hits:
            oid = str(hit.get("objectID") or "")
            if not oid or oid in seen_ids or not oid.isdigit():
                continue
            seen_ids.add(oid)
            records.append(_normalize_algolia_hit(hit, scraped_at=scraped_at))
            if len(records) >= max_items:
                break

        page += 1
        if page >= nb_pages:
            break

    return records, {
        "endpoint": endpoint,
        "query": query,
        "tags": ",".join(tag_parts) if tag_parts else None,
        "numericFilters": ",".join(numeric_filters) if numeric_filters else None,
        "nbHits": total_hits,
        "pagesFetched": pages_fetched,
    }


def scrape_who_is_hiring(
    *,
    hiring_month: str = "",
    query: str = "",
    remote_only: bool = False,
    item_ids: list[Any] | Any | None = None,
    max_items: int = 30,
    http_get_json: HttpJsonGetter = default_http_get_json,
    deadline: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    thread_id: int | None = None
    thread_title: str = ""

    explicit_ids: list[int] = []
    if item_ids:
        raw_list = item_ids if isinstance(item_ids, list) else [item_ids]
        for raw in raw_list:
            parsed = parse_item_id(raw)
            if parsed is not None:
                explicit_ids.append(parsed)

    if explicit_ids:
        thread_id = explicit_ids[0]
    else:
        search_q = f"Who is hiring {hiring_month}".strip() if hiring_month.strip() else "Who is hiring"
        params = {
            "tags": "story,author_whoishiring",
            "query": search_q,
            "hitsPerPage": 30,
        }
        res = http_get_json(f"{ALGOLIA_BASE}/search_by_date", params, _check_deadline(deadline))
        hits = res.get("hits") or []
        candidates = [h for h in hits if "who is hiring?" in (h.get("title") or "").lower()]

        chosen: dict[str, Any] | None = None
        if hiring_month.strip():
            for h in candidates:
                if _match_hiring_month(h.get("title") or "", hiring_month):
                    chosen = h
                    break
            if chosen is None:
                raise ValueError(
                    f"Could not find an 'Ask HN: Who is hiring?' thread matching {hiring_month!r}."
                )
        elif candidates:
            chosen = candidates[0]

        if chosen is None:
            raise ValueError(f"Could not find an 'Ask HN: Who is hiring?' thread matching {hiring_month!r}.")
        thread_id = int(chosen["objectID"])
        thread_title = str(chosen.get("title") or "")

    thread_item = http_get_json(f"{ALGOLIA_BASE}/items/{thread_id}", None, _check_deadline(deadline))
    if not thread_title:
        thread_title = str(thread_item.get("title") or f"HN Thread {thread_id}")

    scraped_at = utc_now_iso()
    query_tokens = [tok.lower() for tok in query.strip().split() if tok.strip()]

    records: list[dict[str, Any]] = []
    raw_children = thread_item.get("children") or []
    for child in raw_children:
        parsed_rec = parse_who_is_hiring_comment(
            comment=child,
            thread_id=thread_id,
            thread_title=thread_title,
            scraped_at=scraped_at,
        )
        if not parsed_rec:
            continue
        if remote_only and not parsed_rec["isRemote"]:
            continue
        if query_tokens:
            haystack = " ".join(
                [
                    parsed_rec.get("company") or "",
                    parsed_rec.get("location") or "",
                    " ".join(parsed_rec.get("roles") or []),
                    parsed_rec.get("salaryHint") or "",
                    parsed_rec.get("rawText") or "",
                ]
            ).lower()
            if not all(tok in haystack for tok in query_tokens):
                continue
        records.append(parsed_rec)
        if len(records) >= max_items:
            break

    return records, {
        "threadId": thread_id,
        "threadTitle": thread_title,
        "totalTopLevelComments": len(raw_children),
        "remoteOnly": remote_only,
        "queryFilter": query or None,
    }


def scrape_item_comments(
    *,
    item_ids: list[Any] | Any | None,
    max_depth: int = 10,
    max_items: int = 30,
    concurrency: int = 10,
    http_get_json: HttpJsonGetter = default_http_get_json,
    deadline: float | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    raw_list = item_ids if isinstance(item_ids, list) else ([item_ids] if item_ids is not None else [])
    parsed_ids: list[int] = []
    seen: set[int] = set()
    for raw in raw_list:
        pid = parse_item_id(raw)
        if pid is not None and pid not in seen:
            seen.add(pid)
            parsed_ids.append(pid)

    if not parsed_ids:
        raise ValueError(
            "Please provide at least one valid HN item ID or URL in 'item_id' "
            "(e.g. '51052051' or 'https://news.ycombinator.com/item?id=51052051')."
        )

    def _fetch_item(iid: int) -> dict[str, Any] | None:
        rem = _check_deadline(deadline)
        data = http_get_json(f"{ALGOLIA_BASE}/items/{iid}", None, rem)
        return data if isinstance(data, dict) else None

    if len(parsed_ids) == 1:
        items = [_fetch_item(parsed_ids[0])]
    else:
        with ThreadPoolExecutor(max_workers=min(concurrency, len(parsed_ids))) as pool:
            items = list(pool.map(_fetch_item, parsed_ids))

    scraped_at = utc_now_iso()
    records: list[dict[str, Any]] = []
    fetched_titles: list[str] = []

    for item in items:
        if not item:
            continue
        if item.get("title"):
            fetched_titles.append(str(item["title"]))
        remaining = max_items - len(records)
        if remaining <= 0:
            break
        records.extend(
            flatten_comment_tree(
                root_item=item,
                max_depth=max_depth,
                max_items=remaining,
                scraped_at=scraped_at,
            )
        )

    return records, {
        "itemIds": parsed_ids,
        "storiesFetched": len([i for i in items if i]),
        "storyTitles": fetched_titles[:5],
        "maxDepth": max_depth,
    }


def scrape_hacker_news(
    *,
    mode: str = "feed",
    feed: str = "top",
    query: str = "",
    tags: str = "story",
    sort_by: str = "relevance",
    author: str = "",
    min_points: int = 0,
    min_comments: int = 0,
    days_back: int = 0,
    hiring_month: str = "",
    remote_only: bool = False,
    item_ids: list[Any] | Any | None = None,
    max_depth: int = 10,
    max_items: int = 30,
    concurrency: int = 10,
    timeout_s: float = 25.0,
    http_get_json: HttpJsonGetter = default_http_get_json,
) -> dict[str, Any]:
    """Unified synchronous pure-stdlib entry point for all 4 Hacker News extraction modes."""
    started = time.perf_counter()
    deadline = time.monotonic() + max(1.0, float(timeout_s)) if timeout_s > 0 else None

    mode = mode.strip().lower()
    if mode not in VALID_MODES:
        raise ValueError(f"Unsupported mode {mode!r}. Expected one of {VALID_MODES}.")
    feed = feed.strip().lower()
    if feed not in VALID_FEEDS:
        raise ValueError(f"Unsupported feed {feed!r}. Expected one of {VALID_FEEDS}.")
    tags = tags.strip().lower()
    if tags not in VALID_TAGS:
        raise ValueError(f"Unsupported tags {tags!r}. Expected one of {VALID_TAGS}.")
    sort_by = sort_by.strip().lower()
    if sort_by not in VALID_SORT_BY:
        raise ValueError(f"Unsupported sort_by {sort_by!r}. Expected one of {VALID_SORT_BY}.")

    max_items = max(MIN_MAX_ITEMS, min(int(max_items), MAX_MAX_ITEMS))
    concurrency = max(MIN_CONCURRENCY, min(int(concurrency), MAX_CONCURRENCY))
    max_depth = max(0, min(int(max_depth), MAX_DEPTH_LIMIT))

    if mode == "feed":
        records, meta = scrape_feed(
            feed=feed,
            min_points=min_points,
            min_comments=min_comments,
            max_items=max_items,
            concurrency=concurrency,
            http_get_json=http_get_json,
            deadline=deadline,
        )
    elif mode == "search":
        records, meta = scrape_search(
            query=query,
            tags=tags,
            sort_by=sort_by,
            author=author,
            min_points=min_points,
            min_comments=min_comments,
            days_back=days_back,
            max_items=max_items,
            http_get_json=http_get_json,
            deadline=deadline,
        )
    elif mode == "who_is_hiring":
        records, meta = scrape_who_is_hiring(
            hiring_month=hiring_month,
            query=query,
            remote_only=remote_only,
            item_ids=item_ids,
            max_items=max_items,
            http_get_json=http_get_json,
            deadline=deadline,
        )
    else:
        records, meta = scrape_item_comments(
            item_ids=item_ids,
            max_depth=max_depth,
            max_items=max_items,
            concurrency=concurrency,
            http_get_json=http_get_json,
            deadline=deadline,
        )

    return {
        "mode": mode,
        "records": records,
        "meta": meta,
        "elapsed_sec": round(time.perf_counter() - started, 3),
    }
