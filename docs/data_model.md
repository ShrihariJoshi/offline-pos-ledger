# Data model

Taken from the Alembic migrations: `central/migrations/versions/0001..0006` and
`store_edge/migrations/versions/0001..0004`. Money is always an integer number of minor units (`BIGINT`), and
the event contract rejects floats anywhere in a payload. "Authoritative" means it is the source records come from;
"derived" means it can be recomputed from authoritative tables.

## Store edge (`store_edge` database)

| Table | Key / uniqueness | Behaviour | Role |
|---|---|---|---|
| `events` | PK `received_seq`; unique `event_id`; stores the fingerprint | insert once; a different payload under the same id is refused (409) | authoritative local copy of every terminal event |
| `sync_batches` | PK `batch_id` | status and lease columns change as the upload progresses | control |
| `sync_batch_events` | PK (`batch_id`, `event_id`); unique `event_id`; unique (`batch_id`, `position`) | trigger `sync_batch_events_immutable` refuses UPDATE/DELETE | a batch's membership never changes, so a retry re-sends exactly the same batch |
| `gift_card_permits` | PK `permit_id` | imported once from Central's signed claims; remaining amount decreases | control |
| `gift_card_triggers` | PK `trigger_id`; unique `event_id` (FK `events`); index `gift_card_triggers_one_per_permit` | single use; consumed in the same transaction as the redemption event | control |

## Central (`central` database)

### Ingestion

| Table | Key / uniqueness | Behaviour | Role |
|---|---|---|---|
| `event_log` | PK `ingest_seq`; unique `event_id`; `fingerprint`, `central_received_at`, `batch_id` | insert only from batch ingestion (no DB trigger blocks UPDATE) | authoritative event record |
| `ingestion_batches` | PK (`store_id`, `batch_id`); batch fingerprint | a retried batch id with the same fingerprint returns the same receipt; a different one is a 409 | authoritative batch record |

### Sales ledger and business days

| Table | Key / uniqueness | Behaviour | Role |
|---|---|---|---|
| `processing_jobs` | PK `job_id`; unique (`store_id`, `batch_id`, `processor_name`); FK `ingestion_batches` | one durable job per batch per processor, created with the batch | control (work queue) |
| `financial_event_processing` | PK `event_id` (FK `event_log`) | records that an event's financial effect was applied | control (exactly-once) |
| `sale_cases` | PK `sale_event_id` | one row per sale, created by the sale or by the first return/void that references it | derived state for reference resolution |
| `sale_actions` | PK `action_event_id` (FK `event_log`); FK `sale_cases` | returns and voids, parked as `PENDING_REFERENCE` until the sale exists | derived state |
| `financial_ledger_entries` | PK `ledger_entry_id`; unique (`source_event_id`, `entry_type`); `adjusts_ledger_entry_id` | **append-only** (trigger `financial_ledger_entries_append_only`); inserts into a closed day are refused (`..._open_day`); correction lineage checked (`..._lineage`) | authoritative financial record |
| `store_day_sales_totals` | PK (`store_id`, `business_date`, `currency`) | updated in the ledger transaction; writes to closed days refused | **derived** read model; rebuilt by `sales_ledger rebuild` |
| `store_settings_versions` | PK (`store_id`, `version`); unique (`store_id`, `effective_from`) | guarded by trigger: versions are added, not edited | authoritative store config (timezone, currency, day start) |
| `store_business_days` | PK (`store_id`, `business_date`) | `OPEN` → `CLOSING` → `CLOSED`, with frozen totals hash; guarded by trigger | authoritative close state |
| `financial_event_context` | PK `event_id` (FK `event_log`) | the original economic date and settings version of each event; guarded against change | authoritative context for adjustments |

### Gift cards

| Table | Key / uniqueness | Behaviour | Role |
|---|---|---|---|
| `gift_card_policies` | PK `policy_version` | versioned policy | config |
| `gift_cards` | PK `gift_card_id`; unique (`gift_card_id`, `currency`); `overspend_limit_minor` (H) | the card and its limit | authoritative |
| `gift_card_funding_lots` | PK `lot_id` | status (`PENDING`/`AVAILABLE`/`HELD`/`DISPUTED`/`REVERSED`) changes | authoritative funding |
| `gift_card_ledger_entries` | unique index (`source_ref`, `entry_type`, `lot_id`) | **append-only**; balance B is always the sum of these rows, never stored; inserts into closed days refused | authoritative money |
| `gift_card_permits` | PK `permit_id` | store-bound escrow; escrow check trigger `check_gift_card_escrow` enforces E ≤ B + H at commit | authoritative escrow |
| `gift_card_permit_allocations` | PK (`permit_id`, `lot_id`) | **append-only** | authoritative lot allocation |
| `gift_card_redemptions` | one-per-source unique indexes | online and reconciled offline redemptions | authoritative |
| `gift_card_control_events` | per card | **append-only** audit of control actions | authoritative |
| `gift_card_overspend_incidents` | PK `incident_id`; unique `event_id` | one incident per redemption that left a card negative | derived, recorded once |
| `store_day_gift_card_totals` | PK (`store_id`, `business_date`, `currency`) | closed days frozen by trigger | **derived**; no rebuild command (known limitation) |

## Relationships

```mermaid
erDiagram
    ingestion_batches ||--o{ event_log : contains
    ingestion_batches ||--o{ processing_jobs : "one per processor"
    event_log ||--o| financial_event_processing : "applied once"
    event_log ||--o| financial_event_context : "economic date"
    sale_cases ||--o{ sale_actions : "returns / voids"
    event_log ||--o{ financial_ledger_entries : source
    financial_ledger_entries ||--o| financial_ledger_entries : adjusts
    financial_ledger_entries }o--|| store_day_sales_totals : "projected into"
    store_settings_versions ||--o{ store_business_days : "cutoff"
    gift_cards ||--o{ gift_card_funding_lots : funds
    gift_cards ||--o{ gift_card_ledger_entries : balance
    gift_cards ||--o{ gift_card_permits : escrow
    gift_card_permits ||--o{ gift_card_permit_allocations : "from lots"
    gift_card_funding_lots ||--o{ gift_card_permit_allocations : ""
    gift_cards ||--o{ gift_card_overspend_incidents : flags
```

## What is rebuildable

- `store_day_sales_totals`: from `financial_ledger_entries` (`python -m app.sales_ledger rebuild`, shadow table and
  SHA-256 compare). The ledger itself is checked against `event_log` by `python -m app.sales_ledger verify`.
- Gift-card balance and escrow: never stored, always computed from ledger entries and permits.
- `store_day_gift_card_totals`: no rebuild command yet.
