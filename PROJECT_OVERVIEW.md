# CarbonLedgerX Project Overview

## 1. Executive Summary

### Purpose and problem solved

CarbonLedgerX (whose user-facing product is still called **TargetTruth** in parts of the code) is a local-first climate commitment failure intelligence platform. It answers a decision-oriented question: given a company's public target, operating footprint, emissions trajectory, and possible abatement actions, how credible is the commitment and how likely is the company to miss it?

The project turns heterogeneous public factor/commitment workbooks into an auditable analytical chain rather than presenting a static ESG dashboard. It normalizes EPA eGRID, UK DEFRA, and SBTi data; constructs a reproducible synthetic company portfolio; calculates and reconstructs emissions; forecasts future trajectories; scores target-miss risk through several independent methods; simulates interventions; and exposes the results through both visual and programmatic interfaces.

### Primary features

- Workbook profiling and resilient Excel extraction with source-sheet provenance.
- Canonical Parquet factor and commitment tables.
- A deterministic, sector-conditioned synthetic portfolio of roughly 500 companies for demonstrations and repeatable modeling.
- Activity-based Scope 1 and Scope 2 calculations, factor mappings, and comparison with an earlier synthetic baseline.
- Annual emissions reconstruction for 2015–2024.
- Two forecast views through 2030: an explainable recursive business-rule forecast and a compact statistical stack selected through walk-forward backtesting.
- Commitment assessment, contradiction flags, heuristic risk/credibility scores, calibrated miss probabilities, and an explicit disagreement-reconciliation layer.
- Intervention simulation, marginal abatement cost (MAC) and feasibility ranking, and company-level decision summaries.
- Board, investor, and lender Markdown evidence packs.
- A Streamlit intelligence console and a typed, read-only FastAPI service over the same processed artifacts.

### Intended audience and use cases

The current repository is a portfolio/demo-grade analytical product for climate analysts, sustainability teams, investors, lenders, boards, technical reviewers, and recruiters. Typical uses are inspecting the credibility of a modeled corporate commitment, explaining why a risk score is high, comparing deterministic and statistical trajectories, auditing emissions assumptions, prioritizing abatement actions, and producing stakeholder-specific evidence. It demonstrates methodology and product architecture; it is **not** a production issuer database, assurance product, or multi-tenant SaaS deployment.

## 2. Tech Stack & Dependencies

### Language, runtime, and packaging

- **Python 3.11+** is the only implementation language. The package version is `0.1.0`.
- **setuptools** (`setuptools.build_meta`) and `wheel` build the `src/`-layout package; `pip` is the documented installer. There is no lock file, so dependency resolution follows bounded ranges in `pyproject.toml`.
- **pytest 8.3–8.x** is both a declared project dependency and the test runner. Pytest adds `src` to `PYTHONPATH` and discovers tests only under `tests/`.

### Application frameworks and core libraries

| Concern | Dependencies | Role |
|---|---|---|
| Tabular processing | pandas, Polars | Pandas is the principal in-code dataframe engine; Polars is declared but is not currently imported by application code. |
| Files and local analytics | PyArrow, DuckDB, openpyxl | Parquet serialization/reads, optional local analytical capability, and Excel workbook access. DuckDB is declared, but serving currently reads Parquet directly through pandas. |
| Modeling | scikit-learn | Naive/trend forecast evaluation plus logistic regression, calibrated classifiers, and tree/gradient-boosting candidates for miss probabilities. |
| Dashboard | Streamlit, Altair, Matplotlib | Interactive application, declarative product charts, and generated evaluation plots. |
| API | FastAPI, Uvicorn, Pydantic, HTTPX | Typed HTTP routes, ASGI server, response schemas, and FastAPI test client support. |
| Configuration | pydantic-settings, python-dotenv | Validated, environment-driven project paths with `.env` loading. |
| Scripts/CLI output | Rich, Typer | Rich supplies console tables and status output. Typer is declared but there is no installed console entry point or Typer application at present. |

There are no external runtime API calls, message brokers, authentication providers, managed databases, or cloud SDKs. The only third-party **data services** are manually supplied public source files from EPA eGRID, DEFRA, and SBTi. Network acquisition is outside the implemented pipeline.

## 3. Repository & Architecture Structure

### Annotated structure

```text
.
├── README.md                    # Product narrative, quickstart, build order, and demo instructions
├── pyproject.toml               # Package metadata, dependency ranges, setuptools, and pytest config
├── .env.example                 # Optional root/raw/interim/processed/output path overrides
├── PROJECT_OVERVIEW.md          # This end-to-end technical guide
├── src/carbonledgerx/
│   ├── api/
│   │   ├── main.py              # FastAPI app and seven read-only route handlers
│   │   ├── schemas.py           # Pydantic response contracts
│   │   └── data_access.py       # Cached Parquet reads and response assembly
│   ├── config/settings.py       # Validated path configuration and cached Settings singleton
│   ├── dashboard/
│   │   ├── app.py               # Streamlit entry point and page-section orchestration
│   │   ├── data_loader.py       # Cached table loading and per-company bundle assembly
│   │   ├── charts.py            # Altair trajectory, risk, intervention, and distribution charts
│   │   ├── components.py        # Reusable Streamlit presentation primitives
│   │   ├── text_blocks.py       # Generated analytical narratives
│   │   └── theme.py             # Product constants, colors, and CSS
│   ├── data/
│   │   ├── catalog.py           # Logical names for required raw eGRID/DEFRA/SBTi files
│   │   ├── profiling.py         # Workbook/sheet quality and machine-friendliness profiling
│   │   ├── interim_writer.py    # Interim Parquet and JSON manifest writes
│   │   └── processed_writer.py  # Processed Parquet and manifest writes
│   ├── parsers/
│   │   ├── base.py              # Parser protocol/base abstraction
│   │   ├── excel_utils.py       # Header detection, normalization, and safe sheet reading
│   │   ├── egrid.py             # eGRID workbook definitions/profiling
│   │   ├── defra.py             # DEFRA workbook definitions/profiling
│   │   ├── sbti.py              # SBTi workbook definitions/profiling
│   │   └── extractors.py        # Nine concrete raw-to-interim table extractors
│   ├── models/
│   │   ├── canonical_tables.py  # eGRID, DEFRA, and SBTi canonicalization
│   │   ├── synthetic_company_panel.py
│   │   ├── factor_mapping.py    # Company-to-grid/fuel/proxy rules
│   │   ├── emissions_baseline.py
│   │   ├── activity_generator.py
│   │   ├── emissions_calculator.py
│   │   ├── history_reconstructor.py / history_summary.py
│   │   ├── forecasting.py       # Deterministic recursive forecast
│   │   ├── backtesting.py / statistical_forecasting.py / forecast_evaluation.py
│   │   ├── commitment_assessment.py / contradiction_engine.py / risk_scoring.py
│   │   ├── probabilistic_scoring.py / probability_evaluation.py
│   │   ├── scoring_reconciliation.py / scoring_audit.py
│   │   ├── intervention_library.py / intervention_simulator.py / mac_ranking.py
│   │   └── evidence_pack.py
│   └── utils/paths.py           # Settings-aware raw/interim/processed/output path helpers
├── scripts/                     # One executable Python entry point per pipeline phase
├── tests/                       # Fifteen integration-heavy smoke-test modules
├── docs/                        # Topic guides, deployment/verification docs, ADRs, archive, and assets
├── data/{raw,interim,processed} # Local/ignored source and generated data contracts
└── outputs/                     # Local/ignored manifests, reports, plots, profiles, and evidence packs
```

### Architectural pattern

This is a **modular monolith with a staged, artifact-driven batch pipeline**. It is neither microservices nor database-backed MVC. Model modules are mostly pure dataframe builders; phase scripts orchestrate builders and persist named Parquet/JSON/Markdown/PNG artifacts; two thin presentation adapters read those artifacts. The files form an implicit directed acyclic graph (DAG), but no workflow scheduler manages it—the documented script order is the orchestration contract.

The design is also CQRS-like in one limited sense: all analytical computation happens at build time, while the API and dashboard are read-only query surfaces. There is no online mutation path. Streamlit and FastAPI do not call the model pipeline; they require its generated outputs to exist first.

### Component interactions and end-to-end data flow

1. A user manually places source workbooks/PDFs in `data/raw/`.
2. Catalog/parser modules locate and inspect those assets. Profiling emits JSON; extractors identify headers, normalize column names, retain provenance, and emit source-shaped Parquet to `data/interim/`.
3. Canonical builders read interim Parquet and create stable eGRID state/balancing-authority factors, DEFRA factors, and SBTi company commitments. A fixed-seed synthetic generator creates the modeled portfolio.
4. Factor mapping associates each synthetic company with state or international electricity proxies, market-based rules, and Scope 1 factor families. Baseline/activity/calculator stages estimate emissions and keep factor references visible.
5. History reconstruction builds one annual row per company from 2015 through 2024. Deterministic forecasting applies explicit growth, efficiency, grid-decarbonization, and renewable-procurement rules. In parallel, walk-forward backtests on 2022–2024 compare last-value and linear-trend models; the winning per-company model generates statistical forecasts and intervals through 2030.
6. Commitment assessment compares projected emissions with a target threshold. Contradiction logic detects mismatches between claims, ambition, support, and trajectory. Heuristic risk and credibility scoring summarize rule-based evidence.
7. Probabilistic scoring builds a modeling dataset, uses a deterministic synthetic label, compares at least four candidate/calibration variants, and emits raw/calibrated miss probabilities. Reconciliation compares probability and heuristic views and chooses an operational score/band while retaining disagreement reasons.
8. Intervention simulation applies adoption, timing, sector applicability, cost, and abatement rules. MAC/feasibility rankings select recommended actions. Evidence generation combines intelligence, interventions, baseline, and assessment into three Markdown briefs for selected companies.
9. The dashboard loads 19 processed datasets into Streamlit's data cache and assembles a `CompanyDashboardBundle`; its sections render executive, trajectory, risk, calculator, intervention, model-quality, portfolio, and evidence views. The API caches seven datasets with `lru_cache`, converts pandas/NumPy values to JSON-native values, validates responses with Pydantic, and returns 404 for unknown companies.

## 4. Setup, Environment & Configuration

### Prerequisites

- Python 3.11 or later and `pip`.
- Enough local disk/memory for multiple MB-scale Excel sources and generated Parquet tables.
- The required directory layout: `data/raw`, `data/interim`, `data/processed`, and `outputs`. `Settings` validates all four directories during initialization; missing directories cause a `ValueError` even before a particular phase needs them.
- The raw public files with the exact catalog names listed below. The repository intentionally ignores and does not distribute these assets.

```text
egrid2022_data.xlsx
egrid2022_data_metric.xlsx
egrid2023_data_rev2.xlsx
ghg-conversion-factors-2025-full-set.xlsx
ghg-conversion-factors-2025-flat-format.xlsx
companies-excel.xlsx
targets-excel.xlsx
2025-GHG-CF-methodology-paper.pdf
```

The catalog includes both DEFRA workbooks and the methodology PDF; build/profiling phases may use different subsets. There is no downloader, checksum registry, secrets requirement, or database migration.

### Environment variables

Copy `.env.example` to `.env` if overrides are needed. All are optional and are read with the `CARBONLEDGERX_` prefix:

| Variable | Default | Meaning |
|---|---|---|
| `CARBONLEDGERX_PROJECT_ROOT` | Repository root inferred from `settings.py` | Base for default directories. |
| `CARBONLEDGERX_RAW_DATA_DIR` | `<root>/data/raw` | Source workbook/PDF directory. |
| `CARBONLEDGERX_INTERIM_DATA_DIR` | `<root>/data/interim` | Extracted source-shaped Parquet directory. |
| `CARBONLEDGERX_PROCESSED_DATA_DIR` | `<root>/data/processed` | Canonical/model output directory. |
| `CARBONLEDGERX_OUTPUTS_DIR` | `<root>/outputs` | Reports, profiles, manifests, plots, and evidence. |

Paths are resolved to absolute paths and must already be directories. One caveat is that API `data_access.py` derives `data/processed` directly from its source location instead of using `Settings`, so a processed-directory environment override affects model/dashboard helpers but not the API.

### Install and validate

Cross-platform shell setup (activation differs on Windows):

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e .
mkdir -p data/raw data/interim data/processed outputs
python scripts/bootstrap_check.py
```

`bootstrap_check.py` validates Python, resolves configured directories, and checks every catalog file. Populate `data/raw/` before expecting it to pass.

### Build order

The complete reproducible order is:

```bash
python scripts/profile_raw_data.py
python scripts/extract_interim_tables.py
python scripts/build_processed_tables.py
python scripts/build_emissions_baseline.py
python scripts/build_forecast_and_assessment.py
python scripts/build_risk_and_contradictions.py
python scripts/build_intervention_scenarios.py
python scripts/build_evidence_packs.py
python scripts/build_activity_and_calculated_emissions.py
python scripts/build_historical_reconstruction.py
python scripts/build_statistical_forecast_and_evaluation.py
python scripts/build_probabilistic_scoring.py
python scripts/build_scoring_reconciliation.py
```

This README order works, but note that evidence packs are generated before later statistical/probabilistic/reconciliation products because evidence currently depends on heuristic commitment intelligence and interventions, not those later layers. Re-running a downstream script does not automatically rebuild stale upstream artifacts.

### Run locally

```bash
python -m streamlit run src/carbonledgerx/dashboard/app.py
python -m uvicorn carbonledgerx.api.main:app --reload
```

Run the commands in separate terminals after editable installation. The dashboard defaults to `http://localhost:8501`; Swagger UI and ReDoc are normally at `http://127.0.0.1:8000/docs` and `/redoc`.

## 5. Data Layer & Storage

### Storage model

There is no relational database, ORM, schema migration tool, or transactional storage. The primary store is local **Parquet**, written through pandas/PyArrow and read directly into memory. JSON manifests capture artifact metadata; Markdown and PNG files capture evidence/evaluation outputs. DuckDB is a declared dependency and ignored file type, but it is not the active persistence layer.

The four filesystem zones enforce a simple data contract:

- `data/raw/`: immutable external Excel/PDF inputs, local only.
- `data/interim/`: normalized but source-shaped extraction outputs with provenance.
- `data/processed/`: canonical and company/model tables used as cross-stage interfaces.
- `outputs/`: manifests, profiles, evaluation metrics/reports/plots, and evidence packs.

All four zones are gitignored. A fresh clone therefore contains code and documentation but no runnable serving data.

### Principal schemas/models

Schemas are implicit dataframe column contracts rather than centrally versioned schema definitions:

- **Factor data:** `egrid_state_factors`, `egrid_ba_factors`, and `defra_emission_factors` retain factor values, geography/category, year, units, and provenance.
- **Commitments and portfolio:** `sbti_company_commitments` joins SBTi company/target information; `company_synthetic_panel` supplies `company_id`, identity, sector/country, revenue/growth, target details, renewable/fleet support, and disclosure claims.
- **Emissions:** `company_factor_mapping`, `company_activity_inputs`, `company_emissions_baseline`, and `company_emissions_calculated` connect activity quantities to Scope 1, location-based Scope 2, market-based Scope 2, totals, factors, and baseline deltas.
- **Time series:** `company_emissions_history_annual` has company-year Scope 1/2/total values for 2015–2024. Deterministic/statistical forecast tables have company-year predictions through 2030, with the statistical table carrying model name and interval bounds.
- **Risk:** assessment, contradiction, heuristic score, probability score, comparison, and reconciliation tables store target gap, flags/counts, 0–100 scores/bands, 0–1 probabilities, alignment, disagreement reasons, and the recommended operational view.
- **Actions/evidence:** scenario and MAC tables hold per-company/per-intervention timing, adoption, abatement, cost, cost per tCO2e, feasibility and ranks. Company intervention intelligence selects the best action; the evidence index points to three generated briefs.

Artifact builders return a shared `ProcessedTableArtifact` dataclass containing the output name, dataframe, notes/assumptions, key fields, and source inputs. Writers create parent directories and persist Parquet/manifests. There is no formal artifact version, lineage database, uniqueness enforcement layer, or compatibility check beyond builder logic and smoke assertions.

## 6. APIs, Interfaces & Integrations

### FastAPI entry point

The ASGI object is `carbonledgerx.api.main:app`. It is read-only and exposes:

| Method and path | Purpose |
|---|---|
| `GET /health` | Status and the seven API-visible dataset names. It confirms route execution, not file readability or freshness. |
| `GET /companies?risk_band=&limit=` | Risk-sorted compact company list; case-insensitive exact risk-band filter; limit 1–500, default 100. |
| `GET /company/{company_id}/overview` | Identity, target/baseline/projection/gap, operational risk, miss probability, credibility, and best action. |
| `GET /company/{company_id}/forecast` | Company metadata and all yearly statistical forecast rows. |
| `GET /company/{company_id}/risk` | Heuristic, probability, credibility, reconciliation, contradiction, and explanatory fields. |
| `GET /company/{company_id}/interventions` | Best intervention plus sorted detailed MAC rankings. |
| `GET /company/{company_id}/evidence` | Evidence availability and paths, or an explicit false/empty payload. |
| `GET /company/{company_id}/full-intelligence` | Composition of overview, risk, forecast, interventions, and evidence responses. |

Pydantic schemas use `extra="ignore"`, so detailed Parquet rows are narrowed to documented response fields. Dataset loads are process-local and unboundedly cached; changed Parquet is not observed until cache/process reset. No CORS middleware, API version prefix, authentication, authorization, rate limiting, pagination cursor, telemetry, or custom exception envelope is configured.

### Streamlit interface

`src/carbonledgerx/dashboard/app.py` calls `main()` when run by Streamlit. A sidebar selects a company from operational-risk-sorted reconciliation data. The main screen then renders an executive verdict and KPI command center, historical/forecast trajectory, risk and score reconciliation, emissions calculator audit, intervention/MAC analysis, model-quality comparisons, portfolio percentile context, and evidence availability. It reads 19 required processed tables in one cached comprehension, so a missing artifact prevents the dashboard from loading rather than degrading individual sections.

### Batch/CLI interfaces

The 14 files in `scripts/` are the supported command-line interfaces. They manipulate `sys.path` to support direct execution, call model builders, persist artifacts, and print Rich summaries. There is no single `build-all` command, package console script, dependency-aware runner, or parameterized job CLI.

### External integrations

- **EPA eGRID 2022/2023:** US state and balancing-authority electricity emissions factors.
- **UK DEFRA GHG Conversion Factors 2025:** fuel/activity conversion factors and methodology reference.
- **Science Based Targets initiative:** company and target workbook metadata.

These are file-level integrations only. The application does not download, refresh, or call these providers at runtime, and it contains no webhooks.

## 7. Testing, CI/CD & Deployment

### Test suite

Run the suite with:

```bash
pytest
```

The 15 smoke modules cover raw parser profiling, interim extraction, canonical tables, factor mapping/baseline, activity/calculator, deterministic forecast/assessment, contradictions/risk, interventions/MAC, evidence packs, history, statistical forecast/evaluation, probabilistic scoring, reconciliation, dashboard loading, and API endpoints. Tests predominantly execute real builders against local raw/generated files, write actual artifacts, and assert existence, non-empty shapes, required fields, ranges, counts, and API status/payloads. FastAPI tests use `TestClient`; there is little mocking and no isolated fixture dataset.

Consequently the suite is closer to an end-to-end pipeline verification suite than fast unit tests. It requires ignored raw datasets and writeable data/output directories, is order/state sensitive if prerequisites are absent, and can modify local generated artifacts. There are no coverage thresholds, property tests, performance tests, type checking, lint configuration, security scans, or dedicated numerical-golden tests.

### CI/CD and deployment

The inspected repository has **no** GitHub Actions workflows, Dockerfile/Compose files, Kubernetes manifests, Terraform, Makefile, release automation, or hosted deployment definition. Deployment is explicitly local-demo oriented:

1. install the editable package;
2. obtain raw files and run the batch pipeline;
3. serve generated Parquet through Streamlit and/or Uvicorn.

Generated data and outputs are intentionally excluded from Git. A real deployment must therefore add a build/data publication mechanism or managed artifact store; cloning the application image/source alone is insufficient. Production work would also separate jobs from serving, replace direct local reads with stable storage, add auth/request controls, version data/models, and add monitoring and release discipline.

## 8. Critical Workflows & Technical Debt / Notes

### Workflow A: raw source to reconciled commitment risk

1. `profile_raw_data.py` asks each source-specific parser to enumerate workbook sheets and assess shapes, columns, nulls, and machine friendliness.
2. `extract_interim_tables.py` invokes nine explicit extractors. Shared Excel utilities scan candidate header rows, normalize/deduplicate names, trim strings, remove empty columns or eGRID field-code rows, and attach source metadata.
3. `build_processed_tables.py` canonicalizes two eGRID years, DEFRA factors, and joined SBTi commitments, then creates the fixed-seed synthetic company panel.
4. `build_emissions_baseline.py` maps companies to eGRID location proxies, market-based rules, and DEFRA Scope 1 families; it uses those mappings to produce an initial emissions baseline.
5. `build_forecast_and_assessment.py` recursively advances the baseline through 2030. Scope 1 efficiency is sector/fleet conditioned; Scope 2 uses activity growth, country grid decarbonization, and procurement effects. Uncertainty expands with horizon. Assessment resolves a target threshold and compares the relevant forecast year (capped at 2030 where necessary) with it.
6. `build_risk_and_contradictions.py` flags optimistic-claim misses, negative implied reductions, material/near-term gaps, weak renewable/market-based support, capped horizons, and ambition without support. Risk scoring adds interpretable components to a base risk and subtracts from a base credibility score, yielding 0–100 bands and a consolidated intelligence row.
7. The later activity/history/statistical path reconstructs 2015–2024 history, runs walk-forward 2022–2024 backtests for last-value versus linear-trend models, chooses a company model, forecasts through 2030, and records interval/aggregate evaluation artifacts.
8. `build_probabilistic_scoring.py` merges assessment, risk, contradiction, forecast-summary, intelligence, and company features. It creates labels from deterministic rules, splits data with a fixed random state, evaluates multiple raw/calibrated classifier candidates, selects one by performance/calibration/explainability rules, and emits company probabilities plus model reports.
9. `build_scoring_reconciliation.py` compares probabilistic and heuristic results. Threshold and evidence rules classify alignment/disagreement, record primary/secondary reasons, and recommend an operational 0–100 score and risk band. Audit outputs segment disagreements and plot score agreement.

### Workflow B: operational risk to action and delivery

1. `build_intervention_scenarios.py` joins baseline, target assessment, heuristic risk, and company profile with a code-defined intervention catalog.
2. Each company/action pair receives a risk-adjusted start year and adoption rate, implementation ramp, sector applicability, abatement estimate, implementation cost, cost per tCO2e, and gap-closure flags.
3. MAC ranking orders economics, while separate abatement and feasibility ranks feed a priority score. Company-level intelligence selects and summarizes the best recommendation rather than assuming cheapest always means best.
4. `build_evidence_packs.py` selects a risk-diverse subset and generates board, investor, and lender Markdown documents plus an index of paths.
5. At request time, the API reads/caches the reconciliation, probability, forecast, intervention, MAC, evidence, and commitment tables and assembles typed views. In parallel, the dashboard joins a broader set into a company bundle and renders the same conclusions with audit charts and narratives.

### Architectural decisions worth preserving

- **Deterministic plus statistical forecasts:** the first explains operational assumptions; the second provides a modest, backtested alternative suitable for short reconstructed histories.
- **Heuristic plus probabilistic plus reconciliation:** disagreement is treated as useful evidence instead of being hidden in one opaque blended score.
- **Artifact-first local architecture:** named intermediate outputs and manifests make transformations reviewable and a portfolio demo reproducible without premature platform infrastructure.
- **Thin delivery surfaces:** neither interface reimplements analytical logic; both consume the built data products.

### Caveats and technical debt

- **Synthetic foundation:** company activity, trajectories, and the deterministic probability labels are synthetic/proxy-driven. Calibrated probabilities are methodological demonstrations, not empirical real-world miss frequencies. Real issuer adapters and matured outcome cohorts are the highest-value next step.
- **Proxy and temporal limitations:** international electricity and company-specific factors use documented proxies; targets beyond 2030 are capped for the current forecast horizon. Historical emissions are reconstructed, so backtests validate behavior against modeled history rather than independently observed issuer histories.
- **Brand inconsistency:** the package/repository is CarbonLedgerX while dashboard/API constants and several docs use TargetTruth. This is understandable migration residue but affects product clarity.
- **Manual DAG and stale data risk:** there is no dependency graph, atomic multi-artifact transaction, freshness metadata enforcement, or automatic invalidation. Scripts can read stale upstream files and partially update a run.
- **Distributed implicit schemas:** dataframe columns are hard-coded across modules. There is no shared schema/version registry, contract validation at boundaries, or artifact/model versioning.
- **Serving fragility:** API paths bypass environment settings; both services eagerly depend on local files; caches do not detect changes; health does not test datasets; and the dashboard requires every mapped table. Multi-process deployments duplicate in-memory data.
- **Operational gaps:** no database, object store, scheduler, downloader/checksums, logging/metrics, auth, rate limiting, CI/CD, container, or production configuration exists.
- **Dependency hygiene:** Polars, DuckDB, and Typer appear aspirational/unused in current code, while pytest and HTTPX are installed as runtime rather than development extras. There is no lock file or separated dev dependency group.
- **Testing gaps:** smoke tests provide broad confidence but depend on large ignored files and generated state. Focused unit tests for formulas/threshold edges, schema contract tests, deterministic golden outputs, lint/type checks, and isolated fixtures would improve speed and diagnosis.
- **Documentation drift:** some commands are Windows-specific, and the verification guide references a nonexistent `list_available_datasets` catalog function. Setup should document source download URLs/licenses/checksums and a cross-platform build command.
- **Scale limits:** direct pandas Parquet scans and whole-table caches are appropriate for ~500 demo companies, but not concurrency, tenant isolation, large issuer universes, or incremental updates. A warehouse/OLAP or service-backed repository would be the natural production boundary.

In short, CarbonLedgerX is unusually complete as an auditable, classical-analytics portfolio system: its strongest qualities are explicit assumptions, layered scoring, evaluation artifacts, and action-oriented outputs. Its main limitation is not missing analytical breadth but the absence of real issuer outcomes and the production data/operations layer needed to turn the local artifact pipeline into a supported service.
