# JobToHired: What really gets people hired?

**An end-to-end data project built on real survey answers from job seekers, job changers, recently hired people and recruiters.**
It compares what candidates *believe* gets people hired with what recruiters *actually* value, and what is making the job market harder.

👉 **[Take the 3-minute anonymous survey](https://forms.gle/eSy4wWhVpZFVFHFP8)**: the dashboard updates automatically as answers come in.

![Overview page](docs/images/overview.png)

🎥 **90-second demo:**


https://github.com/user-attachments/assets/8c9acd74-fcda-4bae-b667-c5ed95902233







---

## Key findings (early results)

> ⚠️ Early findings from a small sample (50 respondents, including 6 recruiters; mostly early-career people in Ireland and India). Treat them as signals, not conclusions. The survey is still open and the numbers update automatically.

1. **The LinkedIn paradox.** Almost every job seeker applies through LinkedIn (97%), but **none of the 10 recently hired people got their job through it**. Their offers came from **employee referrals (4)**, **company websites (3)**, **recruiters reaching out (2)** and a career fair (1).
2. **Candidates underrate qualifications.** The 6 recruiters rated **certifications** and a **relevant degree** 4.7 out of 5, while candidates rated them 3.4 and 3.7.
3. **Candidates overrate mass-applying.** "Applying to many jobs" is rated 2.9 by candidates but only 2.2 by recruiters.
4. **A tailored, short CV matters.** Candidates rate a tailored CV 4.0 and recruiters 4.5. All 6 recruiters reject a CV quickly for **spelling mistakes**, and 5 of 6 for a **generic** or **too long** CV. One recruiter wrote: *"I only glance through a CV for just 30 seconds."*
5. **The market feels hard.** **Visa and work-permit rules** (4.4 out of 5) and **too many applicants per job** (4.3) are the top external pressures, and 53% of job seekers rate their stress 5 out of 5.

| Perception gap | Market & channels |
|---|---|
| ![Perception gap page](docs/images/perception-gap.png) | ![Market and channels page](docs/images/market-channels.png) |

---

## Architecture

```mermaid
flowchart LR
    A[Google Form<br/>branching survey] --> B[Google Sheet]
    B -->|every 6h| C[Azure Function<br/>timer trigger]
    KV[(Azure Key Vault)] -.credentials.-> C
    C --> D[(ADLS Gen2<br/>BRONZE<br/>raw CSV)]
    D --> E[PySpark<br/>schema contract<br/>+ data quality]
    E --> F[(SILVER<br/>clean tables<br/>+ DQ log + quarantine)]
    F --> G[PySpark<br/>star schema]
    G --> H[(GOLD<br/>8 dimensions<br/>5 facts)]
    H --> I[Azure OpenAI<br/>gpt-4.1-mini<br/>theme + sentiment]
    I --> H
    H --> J[Power BI<br/>5-page report]
    GH[GitHub Actions<br/>every 6h, OIDC] -.runs.-> E
    GH -.runs.-> G
    GH -.runs.-> I
```

Everything after the form runs **automatically**. Nobody touches it once it is deployed.

---

## What's inside

### ☁️ Cloud infrastructure (Terraform)
- All Azure resources are defined as code in [`infra/main.tf`](infra/main.tf): resource group, ADLS Gen2 data lake (bronze, silver and gold containers), Key Vault, Azure Function (Flex Consumption), Azure OpenAI and every role assignment.
- **Least privilege everywhere:** each identity gets only the role it needs (for example *Storage Blob Data Contributor* on the lake, *Key Vault Secrets User*, *Cognitive Services OpenAI User*).

### 📥 Ingestion ([`ingestion/`](ingestion))
- A timer-triggered **Azure Function** (every 6 hours) reads the Google Sheet with a read-only service account and lands a raw CSV snapshot in **bronze**, partitioned by ingest date.
- The function signs in with a **managed identity**, and the Google credentials live in **Key Vault**, never in code.

### ⚙️ Data pipeline: bronze → silver → gold ([`pipeline/`](pipeline))
- **Schema contract:** every column is mapped by position and validated by keywords, so the pipeline **stops** if the form changes (schema-drift detection).
- **Silver (PySpark):** cleaning, multi-select answers exploded into rows (handling options that contain commas), rating grids unpivoted from wide to long, free-text "Other" answers mapped to categories, and lineage columns.
- **Data quality:** 7 checks (consent, unknown role, unparsed timestamp, missing country, duplicates, ratings out of range). Failing rows go to a **quarantine table** instead of being silently deleted, every run writes a **DQ log**, and the run **stops** if more than 20% of responses fail.
- **Gold:** a **star schema** with 8 dimensions and 5 fact tables. Every fact carries all dimension keys, so one slicer filters every page. **Reconciliation checks** confirm that gold row counts match silver and that no fact row has a missing key.

### 🤖 AI layer ([`pipeline/ai_themes.py`](pipeline/ai_themes.py))
- **Azure OpenAI (gpt-4.1-mini)** labels every free-text answer with one **theme** from a fixed list of 10 and a **sentiment**.
- **Strict JSON-schema output** and temperature 0: the model can only return a valid label, and the same answer always gets the same label.
- **Incremental:** answers already labelled are skipped, so each run costs almost nothing.
- **Keyless:** API keys are switched off on the Azure OpenAI resource. Only the pipeline's identity can call it.
- **Prompt-injection guard:** the prompt treats each answer as data, not instructions.

### 🔁 Orchestration ([`.github/workflows/pipeline.yml`](.github/workflows/pipeline.yml))
- **GitHub Actions** runs silver → gold → AI every 6 hours, and can also be started by hand.
- It signs in to Azure with **OIDC federated identity**: **no passwords or keys are stored in GitHub**. The trust is bound to this repository's immutable ID and its `main` branch.
- A failed run triggers an email alert.

### 📊 Power BI report ([`powerbi/`](powerbi))
Saved as a **PBIP project**, so the model, the DAX measures and the pages are readable text in this repo, while the **data cache is excluded**.

| Page | What it shows |
|---|---|
| **Overview** | Who answered: roles, experience, countries, survey growth over time |
| **Perception gap** | What candidates think matters vs what recruiters say, with a gap chart and an honest sample-size warning |
| **Market & channels** | External pressures, the channels people use vs the channel that actually got them hired, why recruiters reject CVs |
| **What people say** | AI-labelled themes and sentiment, next to the anonymous quotes |
| **Factor detail** *(drill-through)* | Right-click any factor to see how each group rated it |

Features used: star-schema relationships, a marked date table, sort-by-column, DAX with CALCULATE, REMOVEFILTERS, ALLSELECTED, VAR and DIVIDE, conditional formatting, a dynamic title from a measure, drill-through, a report-page tooltip, synced slicers, page navigation, alt text and a mobile layout.

![What people say page](docs/images/what-people-say.png)

---

## Privacy and security

- The survey is **anonymous**, and respondents confirm they are 18 or older and consent before answering.
- **No survey data is stored in this repository.** Raw and processed data live only in the private data lake; the Power BI data cache and all `_data/` folders are git-ignored.
- **No secrets in code:** managed identities, Key Vault and OIDC are used throughout, and API keys are disabled on the AI service.
- Pipeline logs (which are public on GitHub Actions) print **counts and check results only**, never answers.
- Only the anonymous answer text is sent to Azure OpenAI, which does not use it to train models.

## Limitations

- **Small, convenience sample:** most respondents are early-career people in Ireland and India, reached through my own network, so results do not represent all job seekers.
- **Few recruiters** so far, so recruiter averages can move a lot with each new answer.
- The aim is to collect **100+ responses** (and more recruiters) and publish an updated version.

## Repository structure

```
infra/        Terraform: all Azure resources and role assignments
ingestion/    Azure Function: Google Sheet -> bronze
pipeline/     PySpark silver and gold, data quality, AI layer, lake upload
powerbi/      Power BI report as a PBIP project (no data)
docs/         Build log and screenshots
.github/      GitHub Actions workflow (OIDC)
```

See [`docs/BUILD_LOG.md`](docs/BUILD_LOG.md) for the step-by-step build notes and lessons learned.

## Tech stack

Azure (Functions, ADLS Gen2, Key Vault, OpenAI, managed identities) · Terraform · Python · PySpark · pandas · GitHub Actions (OIDC) · Power BI (DAX, PBIP) · Google Forms and Sheets API

## Author

**Shrovin**. Feedback and suggestions are welcome: open an issue or connect with me on LinkedIn.

License: [MIT](LICENSE)
