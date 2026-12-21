# DX-ADR-010: The DiracX Analytics Platform

## Metadata

- **Created By:** Federico Stagni, Christophe Haen, Dhiraj Kalita
- **Date:** 2026-11-27
- **Status:** Draft
- **Decision Maker(s):** DiracX development team
- **Companion ADRs:** this ADR decides *what the platform is and how data is consumed*; two physical and OLTP-side decisions are recorded separately and are forthcoming: **DX-ADR-011 — the analytics event journal** (the OLTP change-capture construct) and **DX-ADR-012 — the physical lakehouse** (DuckLake over Parquet on S3). Where this ADR depends on either, it points there.

## Abstract

DiracX gets an **Analytics Platform**: an OLAP system that collects, stores, and analyses operational data from every domain DiracX handles — workload (jobs, pilots, transformations), data management, storage — as the successor of the DIRAC "Accounting" and "Monitoring" systems, a distinction the platform deliberately does not keep.

The platform follows an **ELT** architecture: data is *extracted* from the OLTP databases, *loaded* into a **Data Lakehouse** (physical realization: DX-ADR-012), and *transformed* into time-bucketed aggregates for dashboard consumption. Ingestion is **pull-based** and pluggable: scheduled loaders with incremental queries are the default path; an opt-in event stream (Kafka API, e.g. Redpanda) serves high-volume, multi-source, or fan-out installations — including forwarding selected events to OpenTelemetry where a community needs it; and the historic accounting record retained by DIRAC is imported once into the same sources.

## Motivation

DIRAC's operational data is served today by two ageing, custom systems:

- the **Accounting** system, push-based (clients push to a DataStore), holding aggregated records in MySQL with a custom, hardly maintainable plotting stack;
- the **Monitoring** system (which is effectively only used nowadays for WMSHistory), likewise custom, with an OpenSearch-based backend.

Both are replaceable by standard analytics building blocks. The platform's ambition is therefore to be, at a minimum, the successor of DIRAC's entire monitoring and accounting surface, and is expected to grow to every domain DiracX handles — workload (jobs, pilots, transformations/tasks), data management (files, replicas, catalogues), and storage (space usage, transfers) — becoming the single system of record for operational analytics across all of them. Known concrete drivers include analytics for MP jobs and wallclock-time accounting, blocked today by the legacy stack.

The distinction between OLAP and OTEL (OpenTelemetry) is kept deliberately: OLAP answers *"how many jobs ran on site X last month?"* (aggregated, historical); OTEL answers *"why did this specific request fail right now?"* (high-cardinality, real-time, system health). They serve different purposes and must not be mixed. An installation can operate without OTEL; it cannot operate meaningfully without an OLAP — hence the lakehouse is a core dependency and the platform is not optional.

Keeping the two stores apart does not preclude a bridge between them: where a community needs it, the optional event stream (see *Ingestion*) can forward selected events to OTEL as an independent consumer, with the lakehouse remaining the system of record for analytics and OTEL receiving only operational signals.

Further requirements captured with the community:

- VOs must be able to load community-specific data from a DiracX extension.
- It must be possible to load, read, and transform lakehouse data from outside DiracX.
- OLTP sources are not only MySQL (e.g. OpenSearch, Oracle, external APIs).
- The platform must hold, at minimum, **all the data** the legacy DIRAC accounting holds.
- Pre-built dashboard definitions should be persisted in code.
- Building blocks are taken off the shelf wherever possible.
- Concrete reporting obligations (WLCG C-RSG resource reports, LHCC reports) already fix required breakdowns — CPU per site/type/status, storage per tier and data type, weekly or yearly granularity. The catalogue of use cases collected from communities is kept as a living document outside this ADR, so the decision record stays stable as stories evolve.

Legacy systems and the analytics platform coexist during migration: the historic accounting record is imported once into the platform (see *Historic data*), while new data flows in incrementally.

## Specification

### Terminology

The vocabulary of this ADR, used throughout:

- **Analytics platform** (OLAP): the system collecting, storing, and analysing operational data from every DiracX domain — the successor of what DIRAC called "Accounting" and "Monitoring", a distinction the platform deliberately does not keep.
- **OLTP**: the databases hosting the business logic of DiracX, from which analytics data is extracted.
- **Lakehouse**: the append-only, versioned columnar store holding the analytics data of one installation; its physical realization (catalog, file format, transactional protocol) is DX-ADR-012.
- **Ingestion source**: anything that feeds the lakehouse: loaders reading OLTP sources, an event stream fed by external producers, or bulk historic loads.
- **Loader**: a scheduled task that extracts data from one OLTP source and loads it into the lakehouse together with its cursor, in one transaction.
- **Cursor**: the position in an OLTP source beyond which a loader has already collected data, committed in the same transaction as the data it marks.
- **Cursor lag**: how far a cursor trails its OLTP source (source time minus cursor time); the ingestion freshness metric, in both ingestion modes.
- **Natural key**: the key identifying an event in its OLTP source (a journal row's `JournalID`, or `(JobID, SeqNum)` on an execution-history row); the ingestion contract is exactly-once — every source declares a natural key, and the load half drops events whose key is already stored (the dedup mechanics belong to the load transaction, DX-ADR-012).
- **Event stream**: the opt-in, ordered log of domain events (Kafka API, e.g. Redpanda) placed between extraction and load, for installations with high-volume, multi-source, or fan-out needs; also the branch point for forwarding selected events to OpenTelemetry.
- **Raw**: the per-record data of the lakehouse; the source of truth, retained indefinitely.
- **Bucket**: a pre-aggregated, time-binned table derived from raw records to accelerate queries; prunable at any time, since raw can always rebuild it.
- **Bucketing**: the transform that derives buckets from raw records, by time granularity.
- **Source**: a queryable relation of the lakehouse, published with its time column, its dimensions, and its metrics.
- **Dimension**: a column of a source that rows can be grouped or filtered by (e.g. VO, site, owner, status).
- **Metric**: an aggregate computed over rows of a source (e.g. number of jobs, average seconds).
- **Granularity**: the time bucket of a query result: minute, hour, day, week, month, or all.
- **Transition**: a domain state change: one event, with the state left, the state entered, and when it happened.
- **Occupancy**: the number of entities in each state over time, as a level; the level is the sum of every transition before a moment.
- **Snapshot**: a sampled measurement of a level at a point in time (e.g. space used on a storage element); snapshot sources record levels, not events.
- **Backfill**: a one-off bulk import of historic records into the lakehouse, stamped with its origin.
- **Origin**: the provenance of an analytics row: backfilled from a legacy system, or collected live by a loader.
- **Power user**: a member of the community granted direct access to the lakehouse, querying and visualising it per-VO or per-installation without going through the DiracX API.
- **VO scope**: the rule that analytics rows are only visible to the community they belong to: users see their own data, their community's designated roles see all of it, and installation administrators see every community's.

ELT — not ETL — is the ingestion pattern: extract from the OLTP, load into the lakehouse, transform for consumption later.

### Architecture

- **One shared lakehouse per installation**, attached in-process by every writer and reader — no analytics server to deploy. The platform's non-negotiable requirements are multi-table ACID transactions (the property that makes loader cursors atomic) and open file formats (what makes power-user access real); the concrete realization — DuckLake over Parquet on S3-compatible storage, catalog dialect, file layout — is decided in DX-ADR-012.
- **Raw is the source of truth** and is retained indefinitely. **Buckets** are derived accelerators (hour, day) produced by a bucketing task; missing bucket coverage falls back to on-demand aggregation over raw, so any question is always answerable. Buckets are prunable caches.
- **The lakehouse is the integration point.** Nothing in the serving layer depends on how data arrived.

### Ingestion

The lakehouse does not care *how* data is extracted — only that every event arrives exactly once. Every **ingestion source** is built from the same two halves:

- **extract** — an incremental query against one OLTP source from a **cursor** (`WHERE LastUpdateTime > ?`, or `WHERE JournalID > ?` against a row-grained **event journal**) that reconstructs domain events; the event journal is the OLTP-side construct that captures the transitions of tables mutated in place — a **transactional outbox** kept as an event ledger, recorded in DX-ADR-011, and deliberately *not* the aggregate-delta, fold-deleted journal of DX-ADR-009's journalled counters;
- **load** — one lakehouse transaction that appends the new events, updates their aggregates, and records how far it has read.

Every source declares a **natural key** for its events, and load drops events whose key is already stored. Both modes below may extract an event more than once (a loader re-extracts after a failed commit, a producer republishes after a crash); the natural key is what makes the lakehouse exactly-once in both.

Loaders read the **DiracX OLTP**; DIRAC's legacy databases are never read live, and the only legacy data the platform salvages is the AccountingDB record, through the one-off historic import (see *Historic data*).

What sits between extract and load is a deployment choice, selected by configuration, with no change to the source's code.

#### Default: loader

One scheduled DiracX task runs both halves in sequence: it extracts pages from the cursor until caught up or until its batch limit, then commits events, aggregates, and the new cursor **in one transaction** — cursor and data advance atomically.

- **Zero new infrastructure:** runs in the existing task workers against the catalog and object storage.
- **The OLTP is the buffer:** data waits in the OLTP until it is loaded. The cursor only moves forward after a successful commit, so if a run fails, the next run simply reads the same rows again.
- **Ordering:** the periodic-task mutex guarantees one run at a time, so each entity's events are loaded in order.
- **Freshness:** bounded by the loader interval (minutes) — the same commit cadence that bounds freshness in stream mode, chosen to keep the number of data files low.

Intended for most installations: small and medium VOs, and single-source domains.

#### Optional: event stream (Kafka-API)

When an installation's volume or topology outgrows one sequential loader, a Kafka-API log — is placed between the halves. Shipped upstream behind an extra (`aiokafka`); the Kafka-API component can be charted in `diracx-charts` when needed.

- **Producers** run extract continuously at short intervals (seconds) and publish events keyed by entity (e.g. `JobID`), so per-entity order holds within a partition. A producer publishes its cursor only after its events are acknowledged.
- **The consumer** runs load at the commit cadence, reads from offsets stored *in the lakehouse*, and commits them in the same transaction as the data they produced (no consumer-group offsets).

What the stream adds:

- **Extraction continues while the lakehouse is unavailable** (catalog outage, compaction, maintenance, aggregation backlog), up to the stream's retention. This matters for snapshot sources (e.g. pilot occupancy) and for rows hard-deleted soon after their last change.
- **Steady OLTP load:** small frequent queries instead of a burst per commit.
- **Many producers, one lakehouse:** several OLTP sources, producers outside DiracX, and per-domain producers that scale independently — or feeding a different analytics backend, external to DiracX.
- **Fan-out** to consumers other than analytics, in particular **OpenTelemetry** (below).

What it does **not** add: lakehouse write throughput (still one committer per group of tables), nor durability of record — stream retention is a buffer; raw in the lakehouse remains the source of truth.

#### Fan-out to OpenTelemetry

With the stream enabled, its topics can feed OTEL without a second extraction from the OLTP: an OpenTelemetry Collector (e.g. its Kafka receiver) subscribes to selected topics as its own consumer, maps events to OTEL log records or metrics, and exports them to the installation's observability backend.

- **Opt-in, driven by community requirements:** enabled only where a community has a real-time operational need; the loader-only default has no OTEL fan-out.
- **Independent of analytics:** the OTEL consumer has its own offsets; its lag, failure, or removal never affects what reaches the lakehouse, and the lakehouse never reads from OTEL.
- **Selective:** only event types chosen for an operational purpose are forwarded, never whole topics by default — OTEL carries real-time signals, not a second copy of the analytics.

#### Choosing a mode

The mode is set per installation (optionally per ingestion source), not per VO: the lakehouse and the OLTP are shared by all VOs of an installation. Large single-VO installations are the typical stream users; multi-VO installations with modest volume keep the loader.

Move an installation (or one source) to the event stream when any of these holds:

1. **Cursor lag** persistently exceeds a few loader intervals — catch-up no longer fits in one run.
1. A source must be read **more often than the lakehouse commits** (snapshots), or its rows disappear faster than the loader interval.
1. Extraction **must not pause** during lakehouse downtime.
1. More than one producer, or producers **outside DiracX**, feed the same lakehouse.
1. **Consumers other than analytics** need the events, including **forwarding to OpenTelemetry** for a community's real-time monitoring needs.

Both modes expose cursor lag as the ingestion freshness metric; stream mode adds consumer lag. Cursor lag is how an installation knows it has outgrown the loader.

Switching is a configuration change in both directions:

- **Loader → stream:** stop the loader, seed the producer cursor from the lakehouse cursor, start producers and consumer.
- **Stream → loader:** stop producers, let the consumer drain the stream, copy the last producer cursor into the lakehouse cursor, start the loader.

Load deduplicates on the natural key, so any overlap during a switch is harmless.

#### Extensions and placement

Extensions can register additional ingestion sources — an extract half (with its natural key) and a load half; the loader and stream wiring is shared, so every source supports both modes. Loading and reading the lakehouse from outside DiracX is supported by design (any client with catalog and storage credentials attaches to it; DX-ADR-012), or, where the stream is enabled, by publishing to it.

**Loader placement follows OLTP ownership.** A loader lives at the layer owning the OLTP it reads: extraction that is generic to every installation (accounting, jobs, pilots) is a DiracX core task; extraction from a database owned by an extension is an extension task. Which existing exporters are duplicated into which layer, and when, is part of the tasks puzzle to be built later on.

### Historic data

The legacy AccountingSystem retains its **raw accounting records** (the per-report-type table families — `ac_raw_<type>` records plus the `ac_key_*`/`ac_meta_*` tables they resolve through) for the whole history, so the historic record is salvageable at **full fidelity** — no coarser granularity needs to be accepted for old data. (Types may optionally define a `dataTimespan` after which raw records are pruned; where that happened, the legacy adaptive-length bucket tables are the fallback.)

The historic import is **limited to these per-type tables**: no other legacy database is imported. `JobDB`, `JobLoggingDB`, `PilotAgentsDB` and the monitoring record (e.g. WMSHistory) are neither read live nor salvaged — the legacy past enters the lakehouse only as far as the AccountingDB record captured it.

The salvage is a **one-off bulk import**, not a recurring loader:

- Legacy raw records are moved into the corresponding sources (`jobs.accounting`, pilot records into the pilot source), stamped `origin='legacy'` — a provenance dimension every source carries (`live` for loader-collected rows).
- Imported rows have the same schema as live rows. They carry the legacy dimension set; the enriched dimensions (tier, federation, production metadata) are Unknown on them — the legacy OLAP is dumped **as-is** and never enriched.
- If the import runs while the legacy system still operates, it is extended up to a cutover instant T₀; from T₀ on, only live loaders write (see Open Issues for the seam treatment).
- Queries spanning T₀ sum both strata transparently; grouping by an enriched dimension shows the historic part as Unknown — the honest picture of "full history, richer breakdowns from the analytics era onwards".

The new data is thus an **enrichment on top of** the imported history — per-record grain and richer dimensions going forward — while the historic record itself is never rewritten.

### Serving

- **One service, `/api/analytics`** (not one service per domain). Queryable **sources** are namespaced by domain: `jobs.transitions`, `jobs.time_in_status`, `jobs.counts`, `jobs.events`, `jobs.durations`, `jobs.states`, `jobs.pilots` as the first instances; later e.g. `storage.space`, `dm.replicas`.
- Endpoints: `GET /dimensions` (catalogue of sources with their time column, dimensions, and metrics) and `POST /query` (group/aggregate one source by granularity, with dimension filters — including exclusions — over a time range).
- **Granularities** are minute, hour, day, week, month, and all. Pre-aggregated buckets exist at the finest levels (hour, day); weeks and months are bucketed from daily buckets, which always nest into them. Anything the buckets do not cover falls back to on-demand aggregation over raw.
- **Dimensions may be enriched during transform**: they are not restricted to OLTP columns. Site classifications (tier, federation, country) are derived from site metadata, and production metadata (simulation type, data-taking year, working group, event type, collision type, passage/sprucing version) is joined onto job records at extract time. The vocabulary of these dimensions is owned by the configuration.
- **Levels come in two patterns**: occupancy reconstructed from transitions (job and pilot states), and snapshots (sampled measurements such as storage space used). Sources declare which one they are.
- Each request runs its own in-process DuckDB, memory-bounded and concurrency-capped; responses are JSON (Arrow IPC streams are a possible evolution for heavy consumers).
- **Domain instances are adopted separately.** The first declared instance is **workload** — the `jobs.*` and `sites.*` sources above — extracted from the **DiracX OLTP only** (never live dual-reading DIRAC's legacy `JobDB`/`JobLoggingDB` — nor importing them: the historic import salvages only the AccountingDB record, see *Historic data*). Its domain specification — source fields, the **TransformationDB extensions** it presumes (per-parcel execution history, the times, minor and application status), MP core counts, `jobs.accounting`, `sites.capacity`, interval-aware bucketing — lives in the use-case catalogue and will be recorded in a domain ADR when adopted. The next declared instance is **storage** (`storage.*` snapshot sources, popularity, externally fed endpoints), then further domains. Every instance follows the same shape: sources namespaced by domain, carrying `vo` and `origin`, dimensions enriched at transform.

### Access control — VO scope

Visibility is a ladder, enforced **server-side** by injecting filters, never by the dashboard configuration:

| Community role                                 | Sees                                                |
| ---------------------------------------------- | --------------------------------------------------- |
| Community user                                 | only their own activities (`owner` filter injected) |
| Community operator / VO administrator          | everything of their VO                              |
| DiracX administrator (`SERVICE_ADMINISTRATOR`) | everything, across VOs                              |

Sources carry a `vo` dimension; per-user scoping applies wherever an owner dimension makes sense (pilot analytics are VO-scoped). Extensions may override the policy through the `diracx.access_policies` entry point.

### Visualisation

- **Generic users:** pre-built Grafana dashboards using the **Infinity plugin** against `/api/analytics`, with OAuth token passthrough; VO and owner filters are injected by the DiracX API. Users need only a browser.
- **Power users:** direct read access to the lakehouse through its in-process engine (`ATTACH` from DuckDB — notebooks, CLI, or `diracx-mcp`), per-VO or per-installation, without DiracX running. Direct access is governed by storage/catalog credentials (short-lived credentials may be minted by the API).

### Deployment

DiracX runs on Kubernetes via `diracx-charts`.

- **Default (loader):** **zero new services**. Loaders run in the existing task workers, the catalog is the existing SQL, the data lives in the already-required S3.
- **Event stream:** enabled by installing the `aiokafka` extra and turning on the optional Redpanda component in `diracx-charts` (disabled by default), then pointing the ingestion settings at it. This is the only path that introduces a new stateful service. Its sizing (retention, partitions, disk) follows from the longest lakehouse outage it must absorb and the peak extraction rate.
- **OTEL fan-out:** an OpenTelemetry Collector consuming selected topics, deployed with the installation's observability stack; requires the event stream.

## Rationale

- **A lakehouse, not a warehouse or a lake:** raw flexibility with governed, query-optimised layers; DIRAC's legacy accounting "resembles" a warehouse, and the platform preserves its proven bucketing model while making raw data first-class.
- **In-process engine over open formats:** the lakehouse is attached by every reader and writer in-process — API requests and power-user laptops bring their own compute — and its transactional model is what makes loader cursors atomic. The concrete choice (DuckDB + DuckLake) and its justification are DX-ADR-012's.
- **Pull-based extraction:** mirrors how the data already lives (indexed `LastUpdateTime` columns, event journals; DX-ADR-011) and removes the failure-prone push machinery of the legacy accounting clients.
- **Incremental queries over log-based CDC:** no coupling to a specific OLTP implementation, no milli-second-freshness requirement, no triggers or binlog parsing to maintain.
- **Two ingestion modes, one ingestion source:** the loader keeps every installation able to run analytics with nothing new to operate; the event stream exists because high-volume, multi-source, and fan-out installations are real. Both share the extract and load halves and natural-key deduplication, so an installation picks a mode by its operational needs — not by what code exists — and can change its mind with a configuration change. Simplicity is the default; scale is opt-in.
- **The stream as the bridge to OTEL:** the stream is the only point where events exist before aggregation, which makes it the natural branch towards OpenTelemetry. Communities needing real-time operational signals get them as a by-product of the stream, with no second extraction and no change to the analytics path.
- **One shared lakehouse:** cross-domain correlation (jobs with storage, transformations with data movement) is the point of a lakehouse; domain isolation happens at the table level.
- **One analytics service:** the source/dimension/metric query model is domain-agnostic; per-domain services would multiply near-identical routers and foreclose cross-domain queries at the API level.
- **The visibility ladder:** analytics includes per-user detail (owner is a dimension), so server-side filter injection — not dashboard configuration — is what makes the ladder trustworthy; power users are excluded because their direct access is credential-governed.

## Rejected Ideas

- **Developing our own solution:** the market offers standard building blocks; the legacy systems are the cautionary tale.
- **Continuing the OpenSearch-based approach:** issues were opened, no community uptake followed.
- **Log-based CDC** (MySQL binlog, Oracle redo log): coupled to the OLTP technology, perceived as an added complication, and milli-second freshness is not needed.
- **Grafana DuckDB plugin** (direct DB dashboards): not officially supported by Grafana, requires specific images, scalability concerns.
- **Kafka as the mandatory ingestion buffer**: it would force a stateful service on every installation, including the many that will never need it, and it is redundant for correctness — events are reconstructed from full source history and deduplicated on their natural key, and a cursor committed with its data is strictly safer than publish-then-commit. Kept as the opt-in event-stream mode, selected by the criteria in *Choosing a mode*.
- **Sending analytics data to OTEL instead of the lakehouse:** OTEL backends are built for real-time, short-retention signals, not historical aggregation; OTEL receives selected events only, as a downstream consumer of the stream.
- **ETL** (transform before load): raw is the source of truth; transformation happens in the lakehouse, after load.
- **Importing legacy bucket aggregates** for the historic record: the raw accounting records were never pruned, so full-fidelity history is available; bucket rows would only add coarseness. Bucket tables remain the fallback for a type that did prune its raw records.
- **A recurring historic-import loader**: the salvage is a one-off import; recurring machinery would duplicate the live loaders' contract for no benefit.

## Open Issues

- Domain-instance and physical-layer issues (where the accounting quantities live, bucket sizes and retention) are tracked in the companion ADRs and the use-case catalogue, not here.
- The T₀ seam: whether the "import up to T₀, loaders from T₀" contract needs a stricter dedup rule, or the `origin` dimension as audit trail suffices.
- Response format evolution (JSON today; Arrow IPC streams for heavy consumers?).
- Mechanism for designating community operator/VO-administrator roles (per-VO property vs group semantics).
- Default cursor-lag threshold that triggers a move to the event stream, and whether it raises an alert.
- Whether the ingestion mode is per installation only, or per ingestion source.
- Recommended Redpanda retention — it must cover the longest lakehouse outage an installation is willing to absorb.
- Whether producers outside DiracX publish to the stream or write to the lakehouse directly.
- **Which events to forward to OTEL**, and in what form (log records vs derived metrics); data popularity is the first candidate. Each needs a clear operational use the lakehouse cannot serve.
- OTEL cardinality: owner, LFN, and JobID are acceptable as log attributes but not as metric labels.
