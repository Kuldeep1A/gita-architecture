# AI Chat Harness and Local MCP

**Scope:** Grounded, budget-capped scripture chat on `POST /api/v1/gita/chat` backed by deterministic server guardrails, transactional daily model budgets, and server-verified citations—alongside an isolated local Model Context Protocol (MCP) runtime sharing only the read-only scripture store.

**Context:** Extends [Translation and Quotas](../03-translation-and-quotas/README.md) from single-call paid APIs to multi-step LLM agent loops, session safety, and factual verification, designed with clean storage boundaries for Gita V3 distributed scaling.

**Lifecycle Stage:** Planned → Built → Source-Verified (runtime behavior and configuration verified; live refusal rates, average calls per turn, and production latency percentiles pending).

---

## 1. Problem & Architectural Plan

Placing a generative model directly in front of classical scripture creates four production failure modes that prompt instructions alone cannot enforce:

- **Unbounded AI spend:** Off-topic prompts, adversarial inputs, or multi-step tool loops rapidly exhaust daily model quotas.
- **Fabricated quotations:** Even when citing a real passage reference, a model can paraphrase or invent text inside quotation marks.
- **Corrupted multi-turn state:** Concurrent browser tabs, timeouts, or mid-turn disconnects can leave half-written conversation history behind.
- **Unnecessary attack surface:** Exposing MCP tools over the public web API expands authentication, proxy, and quota risk.

Plan 4 isolates two separate runtimes around the same read-only scripture service (Account A Firestore): a hardened public HTTP chat harness running on Cloud Run, and a standalone local `stdio` MCP host with no public HTTP route.

![AI chat harness and local MCP architecture](./assets/ai-chat-harness-and-mcp.png)

---

## 2. Four Defense Layers & Execution Flow

Every chat turn passes through four deterministic server boundaries before and after touching the model:

| Stage | Boundary | Architectural Responsibility |
| :-- | :-- | :-- |
| 1 | **Ingress & Session Lock** | Validates the strict `HttpOnly` caller cookie and session token; enforces an active concurrency ceiling (`16` turns) and a `30 s` wall-clock turn deadline; acquires a per-session lock so duplicate tabs serialize without blocking other users; loads the active passage from Account A. |
| 2 | **Pre-Spend Gate** | Screens the normalized prompt for domain scope, prompt-injection patterns, and supported languages (English/Hindi) before touching quotas or the model. Blocked prompts exit locally with zero model calls and zero spend. |
| 3 | **Budgeted Agent Loop** | Atomically reserves up to `2` model calls against a Pacific-day global budget and increments an HMAC-hashed per-IP daily counter in Account B Firestore. Rebuilds and prunes turn context within `16,000` characters per dispatch, restricts tools to bounded read and navigation lookups (`4` attempts max), and disables prompt-content telemetry export. |
| 4 | **Settlement & Evidence Check** | Refunds unused global model calls on every exit path (completion, error, timeout, or disconnect) while keeping the per-IP daily count consumed. Verifies output language, scope, citation handle bounds, and bans inline quotation marks—replacing violations with a safe fallback and returning authoritative verbatim passages separately from the scripture store. |
| 5 | **Local `stdio` MCP Host** | Runs as an independent local process with logging disabled to protect `stdio` framing. Exposes three read-only tools (scripture catalog, single passage read, paginated section read) with strict argument allowlisting, `4` active lookup slots, a `5 s` timeout, a `24 KiB` payload cap, and shielded cancellation draining. |

![Four defense layers around the LLM](./assets/four-defense-layers.png)

---

## 3. Configured System Guardrails

_(Production defaults; local development profiles relax burst and daily caps for testing.)_

| Guardrail | Default Limit | Enforcement Scope |
| :-- | :-- | :-- |
| Chat burst rate | `5 req/min` | Per client IP (process-local) |
| Daily per-IP chat turns | `4 turns/day` | Account B Firestore (HMAC-hashed IP, Pacific day) |
| Global daily model budget | `400 calls/day` | Account B Firestore (Pacific day) |
| Max model calls per turn | `2 calls` | Reserved upfront; unused calls refunded on exit |
| Active chat concurrency | `16` concurrent turns | Cloud Run instance RAM |
| Turn wall-clock deadline | `30 s` | Covers lock wait, retrieval, and model generation |
| Active session bounds | `1,000` sessions / `30 min` idle / `20` turns | Cloud Run instance RAM |
| Context & memory budget | `16,000` chars / `6` turns / `5` recent refs | Pruned locally before each model dispatch |
| Tool & response limits | `4` lookups / `1,024` output tokens / `4,000` chars | Enforced per turn |
| Local MCP runtime | `4` active lookups / `5 s` timeout / `24 KiB` result | Isolated local `stdio` process (`1–25` passages/page) |

---

## 4. Failure & Error Contracts

### Public Chat API (`POST /api/v1/gita/chat`)

| Status | Trigger Condition | State & Budget Behavior |
| :-- | :-- | :-- |
| `400` | Client disconnects mid-turn | Active session purged; unused global calls refunded |
| `404` | Missing/expired session, cookie mismatch, or `20`-turn cap reached | Rejected before quota reservation |
| `422` | Invalid request schema, unsupported language, or empty/oversized question | Rejected before quota reservation |
| `429` | Burst/daily limit reached or upstream model quota exhausted (`Retry-After: 30`) | Local rejection makes zero writes; upstream `429` refunds unused global calls and purges session |
| `502` | Empty reply or invalid model/tool output structure | Unused global calls refunded; session purged |
| `503` | Concurrency cap (`16`) reached, quota transaction failure, or model outage | Fail-closed on quota errors; upstream `503` refunds unused calls and purges session |
| `504` | Turn exceeds `30 s` deadline (including lock wait) | Cancelled cleanly; session purged; unused global calls refunded |

### Local MCP Host (`stdio`)

| Error Code          | Trigger Condition                                                                 |
| :------------------ | :-------------------------------------------------------------------------------- |
| `INVALID_PARAMS`    | Unknown tool requested                                                            |
| `invalid_arguments` | Unexpected fields or malformed reference shape                                    |
| `busy`              | All `4` active storage lookup slots are occupied (catalog listing bypasses slots) |
| `deadline_exceeded` | Storage read exceeds `5 s` (slot held until cancelled read finishes draining)     |
| `result_too_large`  | UTF-8 JSON exceeds `24 KiB` (section reads paginate greedily before failing)      |

---

## 5. Verification Status & Evolution Path (V2 → V3)

| Area | Status | Notes |
| :-- | :-- | :-- |
| Pre-spend gate, two-tier session locks, Pacific-day reservation/refund, post-generation evidence checks & `stdio` MCP isolation | **Verified** | Audited against production runtime behavior and configuration |
| Right-sized session state & Gita V3 upgrade path | **Planned Boundary** | Keeping active sessions in process RAM fits single-instance Cloud Run at minimal cost today. Moving to multi-instance Cloud Run or GKE in Gita V3 will externalize session and context state into Redis while keeping the harness rules, read-only scripture store, and transactional budget contracts unchanged. |
| Production refusal ratio, average calls/turn & latency percentiles | **Unmeasured** | Pending sustained live user traffic |

---

**Related Engineering Docs:** [System Design Guide (Medium)](https://kuldeep1a.medium.com/designing-a-production-ai-chat-harness-pre-spend-gates-atomic-llm-budgets-verified-citations-31874e0b6fc5), [Production Trade-Offs & Edge Cases (Substack)](https://kuldeep1a.substack.com/p/why-prompts-arent-guardrails)

_Documented by Kuldeep Dhangar_ · [LinkedIn](https://www.linkedin.com/in/Kuldeep1A) · [Live Site](https://gita.kuldeep1a.com)
