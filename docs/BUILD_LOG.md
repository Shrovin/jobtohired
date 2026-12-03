# Build log

## Step 1: Survey (Nov 2026)
- What I built: A branching Google Form with 4 paths (job seekers, people wanting a change, recent hires, recruiters) and 33 questions.
- Key decision: Launched on Google Forms instead of building my own website first, so I could start collecting responses straight away.
- Problem I found: One grid label had a typo ("Interview skills."), which doesn't match the other grids. I'll clean it in the pipeline instead of editing the live form.
- Result: Tested every path, froze v1, and got 7 real responses in the first day.

## Steps 2–4: Cloud ingestion and data pipeline

- **Infrastructure as code (Terraform):** ADLS Gen2 lake (bronze/silver/gold), Key Vault (RBAC), Azure Function (Flex Consumption), managed identities with least-privilege roles.
- **Ingestion:** timer-triggered Azure Function reads the Google Sheet every 6 hours (credentials from Key Vault) and lands raw CSV snapshots in bronze, partitioned by ingest date.
- **Schema contract:** positional column mapping validated by keywords, so the pipeline stops if the form changes (schema drift detection).
- **Silver (PySpark):** cleaning, multi-select explode, wide-to-long unpivot of rating grids, lineage columns.
- **Data quality:** 7 checks, quarantine table instead of silent deletion, DQ log history per run, and the run stops if more than 20% of responses fail.
- **Gold:** star schema (8 dimensions, 4 facts); every fact carries all dimension keys; reconciliation checks against silver and no missing keys.
- **Orchestration:** GitHub Actions every 6 hours with OIDC federated identity (no stored secrets), bound to the repo's immutable ID.
- **Lesson learned:** GitHub's OIDC subject now uses immutable owner and repo IDs, so the federated credential must match `repo:owner@id/repo@id:ref:...`.
## Step 6: AI layer

- **Azure OpenAI** (gpt-4.1-mini, Sweden Central) created with Terraform, with **API keys disabled**: only the pipeline's managed identity (OIDC) and the developer can call it, using the least-privilege "Cognitive Services OpenAI User" role.
- **ai_themes.py** labels every free-text answer with one **theme** from a fixed taxonomy (10 themes) and a **sentiment**, using **strict JSON-schema output** and temperature 0, so the model can only return valid, repeatable labels.
- **Incremental:** previously labelled answers are skipped, so only new answers are sent to the model and the cost is near zero.
- **Safeguards:** the prompt treats answers as data, not instructions (prompt-injection guard); a check stops the run if any answer is missing a label; logs show counts only, never the answers.
- Output: `gold/fact_text_themes` with dimension keys, so Power BI can slice themes by role and country.