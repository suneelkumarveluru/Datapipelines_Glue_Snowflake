# Retail ingestion contract v1

All upstream producers provide **full after-images** for I (insert) or U (update) and business keys
only for D (delete). A U before I is treated as a full after-image (upsert). No partial update is
supported. There is no external mutation of an already published batch; issue a new batch for corrections.

## Envelope

```json
{"event_time":"2026-01-02T09:00:00Z","sequence":"1","operation":"I","record":{"order_id":"O1","customer_id":"C1","status":"PAID","currency":"USD","ordered_at":"2026-01-02T09:00:00Z"}}
```

| Field | Contract |
| --- | --- |
| event_time | Exactly UTC ISO-8601 seconds `YYYY-MM-DDTHH:mm:ssZ` |
| sequence | Nonnegative source sequence, at most 18 digits; tie-breaks same timestamps |
| operation | I, U or D, case normalized |
| record | JSON object containing the entity's required fields |

Each entity is identified by the manifest rather than an untrusted field in the record. IDs are
1–64 ASCII letters, numbers, underscores or hyphens; colons are reserved for composite keys.
Whitespace is trimmed, status/currency/segment/country normalized to uppercase. Unknown JSON fields
are ignored (versioned allowlist); incompatible changes require a separately deployed contract version.

## Entity domains

| Entity | Key | Required after-image fields | Validation |
| --- | --- | --- | --- |
| customers | customer_id | customer_id, segment, country, email | CONSUMER/BUSINESS/PARTNER; two-letter country; email syntax |
| products | product_id | product_id, product_name, category, unit_price | Text length 1–200; nonnegative money |
| orders | order_id | order_id, customer_id, status, currency, ordered_at | PLACED/PAID/SHIPPED/CANCELLED; three-letter currency; UTC timestamp |
| order_items | order_id + line_id | order_id, line_id, product_id, quantity, unit_price, discount | Positive integer quantity (up to seven digits); discount <= gross |
| payments | payment_id | payment_id, order_id, status, amount, currency, method | PENDING/SETTLED/REFUNDED/FAILED; CARD/BANK/WALLET/CASH |

Money uses up to 12 integer digits and 2 fractional digits, serialized as canonical decimal strings.
Currency codes are syntactically validated; production should join a supported ISO code reference table.
No FX conversion is implied; all aggregates partition by currency. Discount represents total line discount,
not per-unit discount. No card numbers, CVVs or banking credentials are part of the contract.

## Manifest

The manifest is the commit marker. A publisher uses conditional writes and publishes it last.

```json
{
  "schema_version": 1,
  "batch_id": "b001",
  "files": [
    {
      "entity": "orders",
      "key": "bronze/batch_id=b001/orders/events.jsonl",
      "rows": 2,
      "size": 373,
      "etag": "\"0123456789abcdef0123456789abcdef\""
    }
  ]
}
```

Example sizes and ETag are placeholders; the publisher discovers the actual values. Manifests require
1–1000 distinct positive-row files, safe keys within the expected batch/entity, and size <= 2 MB.
Each individual sample-publisher file is capped at 50 MB. ETag is used as an object-version marker,
not a cryptographic checksum; a SHA-256 of the manifest is registered in Snowflake. Producers should
further use S3 Object Lock or a controlled bucket policy when regulatory retention requires it.

## Data quality and history semantics

The Spark layer emits row-level reason codes and rejects malformed, missing or invalid field values.
The threshold is enforced separately for every included entity, default 25%. A fully rejected or empty
entity, or mismatched file counts, fails the batch. Invalid records are quarantined in S3 and not loaded.
The warehouse additionally checks order/customer as-of-time references, line/order and line/product
references, payment/order references and payment/order currency. Zero active orphan relationships are
allowed by default. It is a **whole-batch transaction**, not a partial warehouse commit.

The canonical event ID is SHA-256 of normalized entity, key, event time, sequence, operation and payload.
Identical events across files/batches are one ledger record. On equal timestamp and sequence, event ID
breaks ties deterministically; `DQ_EVENT_CONFLICTS` reports the ambiguity for source investigation.
A delete is a ledger fact that closes a history interval / hides current state, not physical deletion.
Customer history uses half-open `[valid_from, valid_to)` validity intervals derived from all events.
