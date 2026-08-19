# Solution

## What was broken, and why

The service had a few production-only failures that the visible tests did not catch. First, idempotency was unsafe: ingestion checked `EventExists` and then inserted into `events`, but `event_id` was not unique in Postgres. Under concurrent retries, two requests could both observe “not found”, both insert, and both increment stats. Second, stats drifted because every accepted webhook incremented account totals, even when the call status was `failed` or `no_answer`. Third, recording processing ran in a goroutine with the request context; once the HTTP handler returned, that context was canceled, so `MarkRecordingProcessed` could fail and the error was swallowed, which explains both “recordings never get marked processed” and “nothing in the logs”. Finally, the stats endpoint only read the in-memory cache, which started empty on every process restart, so totals appeared to disappear after deploys even though Postgres still had the durable `account_stats` rows.

## Why I chose this deduplication strategy

I used Postgres as the source of truth for deduplication by adding a unique index on `events.event_id` and changing insertion to be atomic. `InsertEvent` now returns whether it actually inserted a row, and ingestion only updates calls/stats when that insert succeeds. I chose this over a Redis-only lock or key because the event record already has to be persisted in Postgres, and the database uniqueness constraint gives crash-safe, deploy-safe correctness in the same system of record. Redis could reduce database work at higher scale, but by itself it would add another consistency boundary and would still need careful TTL and recovery semantics.

## What I would change for 10,000 webhooks/second

At that volume I would separate acknowledgement from heavier processing. The webhook handler would perform minimal validation plus idempotent event persistence, then enqueue follow-up work for call mutation, stat aggregation, and recording handling. I would likely move the hot aggregate off a per-process map to a shared read model or derive it from a stream processor / batched updater so multiple instances stay consistent. I would also make recording work explicitly durable with retries and backoff, add metrics for duplicate rate and processing lag, and consider Redis only as a performance optimization in front of the Postgres uniqueness guarantee rather than as the primary correctness mechanism.
