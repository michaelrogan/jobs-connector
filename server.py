"""
Job-Velocity MCP Connector (SRC-JOBS, free P0 — company careers pages)
======================================================================

A Model Context Protocol server for hiring-velocity signals from company career
pages — the FREE P0 path your blueprint calls for ("scrape company careers pages
before buying LinkedIn/Indeed feeds"). It serves SRC-JOBS for ThirdWave as the
Tier-1 lead indicator: AI/automation hiring velocity, which leads filing-visible
margin gains by 12-18 months.

HOW (the legitimate free path): most career pages are powered by a few Applicant
Tracking Systems that expose PUBLIC JSON job-board APIs — Greenhouse, Lever, and
Ashby — designed to be read by the page's own embed (no key, no OAuth). This
connector reads those, instead of scraping LinkedIn/Indeed HTML (ToS-locked and
cloud-blocked). Far cleaner, and it's exactly the company's own careers feed.

Tools:
  * find_job_board    -> detect which ATS a company uses + its board token
  * ai_hiring_signal  -> the ThirdWave Tier-1 metric: total open roles, the
                         AI/automation/ML/data role count + share, the AI role
                         titles, and the hiring departments
  * job_postings      -> the role list, optionally filtered by keyword

PIT note: SRC-JOBS is PIT_NONE — one pull is a SNAPSHOT (level), not velocity.
Velocity = comparing snapshots over time, so the whole edge (the 12-18mo lead) is
worthless unless you snapshot from TODAY. Pair with the archiver and record each
pull (company + role + date).

Coverage: companies on Greenhouse / Lever / Ashby (this skews to tech and
AI-native employers — exactly ThirdWave's hunting ground). Companies on Workday /
Taleo / custom sites won't auto-resolve; supply ats+token if known, else fall
back to the manual portal / web search for those.

Licensing: uses each ATS's public job-board endpoint (the one the careers page
itself calls). Be a polite client; respect each employer's terms. (LIC_TOS_CHECK.)

Transports: stdio (default) or streamable-http (MCP_TRANSPORT=http -> /mcp).
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

MAX_RPS = float(os.environ.get("JOBS_MAX_RPS", "3"))
USER_AGENT = os.environ.get("JOBS_USER_AGENT",
                            "job-velocity-mcp/1.0 (investment research)")
GH = "https://boards-api.greenhouse.io/v1/boards"
LEVER = "https://api.lever.co/v0/postings"
ASHBY = "https://api.ashbyhq.com/posting-api/job-board"

# AI / automation role classifier (ThirdWave Tier-1).
_AI_PHRASES = [
    "machine learning", "artificial intelligence", "deep learning", "data scien",
    "data engineer", "mlops", "ml ops", "computer vision", "generative",
    "prompt engineer", "applied scien", "research scien", "automation",
    "robotic process", "natural language", "neural", "ai/ml", "ml/ai",
    "ai engineer", "ai product", "ai platform", "foundation model",
]
_AI_TOKENS = ["ai", "ml", "nlp", "llm", "llms", "rpa", "genai"]
_AI_RE = re.compile(
    r"(?:" + "|".join(re.escape(p) for p in _AI_PHRASES) + r")|"
    r"\b(?:" + "|".join(_AI_TOKENS) + r")\b", re.IGNORECASE)

_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
mcp = FastMCP("job-velocity", transport_security=_security)


# ----------------------------------------------------------------------------
# HTTP layer
# ----------------------------------------------------------------------------

class _RateLimiter:
    def __init__(self, rps: float) -> None:
        self._min_interval = 1.0 / rps
        self._last = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            delta = time.monotonic() - self._last
            if delta < self._min_interval:
                await asyncio.sleep(self._min_interval - delta)
            self._last = time.monotonic()


_limiter = _RateLimiter(MAX_RPS)


async def _get_json(url: str, params: dict | None = None) -> tuple[Any, int]:
    await _limiter.wait()
    async with httpx.AsyncClient(timeout=30.0, follow_redirects=True,
                                 headers={"User-Agent": USER_AGENT,
                                          "Accept": "application/json"}) as c:
        r = await c.get(url, params=params or {})
        if r.status_code == 200:
            try:
                return r.json(), 200
            except Exception:
                return None, 200
        return None, r.status_code


def _slug_candidates(company: str) -> list[str]:
    base = company.strip().lower()
    alnum = re.sub(r"[^a-z0-9]", "", base)
    hyphen = re.sub(r"[^a-z0-9]+", "-", base).strip("-")
    out = []
    for s in (alnum, hyphen, base.replace(" ", "")):
        if s and s not in out:
            out.append(s)
    return out


# ----------------------------------------------------------------------------
# ATS adapters -> normalized job dicts
# ----------------------------------------------------------------------------

async def _fetch_greenhouse(token: str) -> tuple[list[dict] | None, int]:
    body, code = await _get_json(f"{GH}/{token}/jobs", {"content": "false"})
    if code != 200 or not isinstance(body, dict) or "jobs" not in body:
        return None, code
    jobs = []
    for j in body.get("jobs") or []:
        depts = j.get("departments") or []
        jobs.append({
            "title": j.get("title"),
            "location": (j.get("location") or {}).get("name"),
            "department": depts[0].get("name") if depts else None,
            "url": j.get("absolute_url"),
            "updated": j.get("updated_at"),
        })
    return jobs, 200


async def _fetch_lever(token: str) -> tuple[list[dict] | None, int]:
    body, code = await _get_json(f"{LEVER}/{token}", {"mode": "json"})
    if code != 200 or not isinstance(body, list):
        return None, code
    jobs = []
    for j in body:
        cat = j.get("categories") or {}
        jobs.append({
            "title": j.get("text"),
            "location": cat.get("location"),
            "department": cat.get("department") or cat.get("team"),
            "url": j.get("hostedUrl"),
            "updated": j.get("createdAt"),
        })
    return jobs, 200


async def _fetch_ashby(token: str) -> tuple[list[dict] | None, int]:
    body, code = await _get_json(f"{ASHBY}/{token}", {"includeCompensation": "false"})
    if code != 200 or not isinstance(body, dict) or "jobs" not in body:
        return None, code
    jobs = []
    for j in body.get("jobs") or []:
        if j.get("isListed") is False:
            continue
        jobs.append({
            "title": j.get("title"),
            "location": j.get("location"),
            "department": j.get("department") or j.get("team"),
            "url": j.get("jobUrl") or j.get("applyUrl"),
            "updated": j.get("publishedDate") or j.get("updatedAt"),
        })
    return jobs, 200


_ADAPTERS = {"greenhouse": _fetch_greenhouse, "lever": _fetch_lever,
             "ashby": _fetch_ashby}


async def _resolve(company: str, ats: str | None, token: str | None
                   ) -> tuple[str | None, str | None, list[dict] | None]:
    """Return (ats, token, jobs) — using explicit ats/token, else probing."""
    if ats and token:
        a = ats.strip().lower()
        if a in _ADAPTERS:
            jobs, _ = await _ADAPTERS[a](token)
            return (a, token, jobs)
    tokens = [token] if token else _slug_candidates(company)
    order = [ats.strip().lower()] if (ats and ats.strip().lower() in _ADAPTERS) \
        else ["greenhouse", "lever", "ashby"]
    for a in order:
        for t in tokens:
            jobs, code = await _ADAPTERS[a](t)
            if jobs is not None:
                return (a, t, jobs)
    return (None, None, None)


def _classify(jobs: list[dict]) -> dict:
    ai = [j for j in jobs if j.get("title") and _AI_RE.search(j["title"])]
    depts: dict[str, int] = {}
    for j in jobs:
        d = j.get("department") or "(unspecified)"
        depts[d] = depts.get(d, 0) + 1
    top = sorted(depts.items(), key=lambda x: x[1], reverse=True)[:8]
    return {
        "total_open_roles": len(jobs),
        "ai_automation_roles": len(ai),
        "ai_share_pct": round(len(ai) / len(jobs) * 100, 1) if jobs else 0.0,
        "ai_role_titles": [j["title"] for j in ai][:40],
        "top_departments": [{"department": d, "open_roles": n} for d, n in top],
    }


# ----------------------------------------------------------------------------
# Tools
# ----------------------------------------------------------------------------

@mcp.tool()
async def find_job_board(company: str, token: str | None = None) -> dict:
    """Detect which ATS a company uses and its board token.

    Probes Greenhouse, Lever, and Ashby with the company's name slug (or a token
    you supply). Use the returned ats+token in the other tools for a direct hit.

    Args:
        company: Company name (e.g. "Stripe", "Anthropic").
        token: Optional known board token to verify directly.
    Returns:
        The matching ATS, the working token, and the current open-role count.
    """
    ats, tok, jobs = await _resolve(company, None, token)
    if jobs is None:
        return {"company": company, "found": False,
                "note": "Not found on Greenhouse / Lever / Ashby with the name "
                        "slug. The company may use Workday/Taleo/custom, or a "
                        "different token — supply ats+token if you know it, or "
                        "fall back to the manual portal / web search."}
    return {"company": company, "found": True, "ats": ats, "token": tok,
            "open_roles": len(jobs),
            "note": "Reuse ats+token in ai_hiring_signal / job_postings."}


@mcp.tool()
async def ai_hiring_signal(company: str, ats: str | None = None,
                           token: str | None = None) -> dict:
    """Company's AI/automation hiring snapshot (ThirdWave Tier-1).

    Total open roles, the AI/automation/ML/data role count and share, the AI role
    titles, and the hiring departments. This is the Tier-1 lead indicator (AI
    hiring leads filing-visible margins by 12-18 months).

    Args:
        company: Company name.
        ats: Optional "greenhouse" / "lever" / "ashby".
        token: Optional board token (skips auto-detect).
    Returns:
        The hiring snapshot with the AI/automation breakdown.
    """
    a, tok, jobs = await _resolve(company, ats, token)
    if jobs is None:
        return {"company": company, "found": False,
                "note": "Couldn't resolve the job board. Try find_job_board, or "
                        "supply ats+token."}
    sig = _classify(jobs)
    return {
        "company": company, "ats": a, "token": tok, "found": True,
        **sig,
        "interpretation": "A high or rising AI/automation share is the ThirdWave "
                          "Tier-1 signal. It LEADS margin gains by 12-18 months.",
        "pit_note": "Snapshot only (PIT_NONE). Record this with today's date and "
                    "re-pull over time — velocity is the signal, not the level.",
    }


@mcp.tool()
async def job_postings(company: str, ats: str | None = None,
                       token: str | None = None, keyword: str | None = None,
                       limit: int = 50) -> dict:
    """The role list for a company, optionally filtered by keyword.

    Args:
        company: Company name.
        ats: Optional "greenhouse" / "lever" / "ashby".
        token: Optional board token.
        keyword: Optional case-insensitive title filter (e.g. "engineer", "sales").
        limit: Max roles to return (default 50).
    Returns:
        Matching open roles (title, location, department, url).
    """
    a, tok, jobs = await _resolve(company, ats, token)
    if jobs is None:
        return {"company": company, "found": False,
                "note": "Couldn't resolve the job board. Try find_job_board."}
    rows = jobs
    if keyword:
        k = keyword.strip().lower()
        rows = [j for j in jobs if j.get("title") and k in j["title"].lower()]
    return {"company": company, "ats": a, "token": tok, "found": True,
            "total_open_roles": len(jobs), "matched": len(rows),
            "keyword": keyword, "roles": rows[:max(1, limit)]}


# ----------------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------------

if __name__ == "__main__":
    import sys
    print(f"[job-velocity] build-1 | dns_rebinding_protection="
          f"{_security.enable_dns_rebinding_protection} | "
          f"ats=greenhouse+lever+ashby | no_key | "
          f"transport={os.environ.get('MCP_TRANSPORT', 'stdio')}",
          file=sys.stderr, flush=True)
    transport = os.environ.get("MCP_TRANSPORT", "stdio").lower()
    if transport in ("http", "streamable-http", "streamable_http"):
        mcp.settings.host = os.environ.get("HOST", "0.0.0.0")
        mcp.settings.port = int(os.environ.get("PORT", "8000"))
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
