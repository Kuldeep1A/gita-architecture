# Gita Architecture

Engineering documentation behind **[gita.kuldeep1a.com](https://gita.kuldeep1a.com)** - a production platform for the Bhagavad Gita and classical Sanskrit texts.

This repository captures both sides of the work: **how each system was planned before building**, and **what I verified, fixed, and learned after shipping**.

---

## Private Repository Preview

<p align="center">
  <img src="./diagrams/repo/gita-repo-overview.png" alt="Gita private repository overview" width="100%" />
  <br />
  <sub>Private repo overview</sub>
</p>

<details>
  <summary><b>View original screenshot</b></summary>
  <br />
  <p align="center">
    <img src="./diagrams/repo/gita-repo-details.png" alt="Gita private repository structure and work" width="100%" />
  </p>
</details>

---

## What This Repo Contains

Each plan documents one core engineering layer - covering the architecture, request flow, configured limits, failure contracts, and real-world trade-offs.

| Plan | Focus | Documentation |
| :-- | :-- | :-- |
| **02** | Edge caching, proxy hygiene, Protobuf delivery & keyless Firestore reads | [Public Reads and Edge Caching](./architecture/02-public-reads-and-edge-caching/README.md) |
| **03** | Multi-tier translation caching, single-flight coalescing & atomic cost quotas | [Translation and Quotas](./architecture/03-translation-and-quotas/README.md) |
| **04** | Grounded ADK/Gemini chat harness, pre-spend gates, verified citations & local MCP | [AI Chat Harness and Local MCP](./architecture/04-ai-chat-harness-and-mcp/README.md) |
| **05** | Gemini Live **(Gemini 4 Live)** WebSocket admission, rolling 24h quotas, `480 ms` First Audio Gate & same-socket ADK supervision | [Live Voice and Supervision](./architecture/05-live-voice-and-supervision/README.md) |

---

## Repository Structure

```text
gita-architecture/
├── architecture/
│   ├── 02-public-reads-and-edge-caching/ # Edge caching & public read path
│   ├── 03-translation-and-quotas/        # Paid translation & atomic budgets
│   ├── 04-ai-chat-harness-and-mcp/      # AI chat harness & local MCP
│   └── 05-live-voice-and-supervision/   # Gemini Live (Gemini 4 Live) voice & ADK supervision
├── diagrams/
│   └── repo/                             # Private repo preview screenshots
└── README.md
```

---

**Tools & Workflow:** Built and documented with Gemini, ChatGPT, Claude, and their agentic tools to speed up coding and drafting - while **I own** the architecture, trade-offs, and understanding before building and after shipping, as I move toward AI and harness engineering.

_Documented by Kuldeep Dhangar_ · [LinkedIn](https://www.linkedin.com/in/Kuldeep1A) · [Live Site](https://gita.kuldeep1a.com)
