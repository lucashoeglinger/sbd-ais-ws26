# Exercise 9: The dashboard, on demand

## 1. Design

### Where the work happens and why
In the unindexed baseline, **FAST** and **SCALES** both fail because 10 refreshes per second across 50 screens saturate Pinot's 2 CPU cores:
* **Crash report** is primarily a **search/filter** bottleneck: it evaluates a case-insensitive regex (`REGEXP_LIKE(content, '(?i)crash')`) and severity filter across over 2.1 million rows on every query, taking 1,925 ms even when run alone.
* **Error rate** is primarily a **counting/aggregation** bottleneck: with no `WHERE` clause, every query scans all ~2.07 million records and reads over 4.14 million column values to compute `GROUP BY interval_start, status`, causing queries to pile up under 10 refreshes/s.

To solve both bottlenecks at **write time (ingestion)** rather than repeating the work on every screen refresh, the solution uses **two tables** consuming from the `logs` Kafka topic:
1. **`logs` (Raw REALTIME table):** Unchanged from the baseline. It keeps every raw log record so ad-hoc ("new") questions can be answered within 5 seconds without schema changes.
2. **`logs_rollup` (Pre-aggregated REALTIME rollup table):** Uses **ingestion transforms** (`round("timestamp", 10000)` to compute `interval_start`, and a `CASE` transform to extract `crash_user` only when a record is a `High`/`Critical` crash, defaulting to `''` otherwise) combined with **ingestion aggregation** (`COUNT(*)` stored as `records`) and an **inverted index** on `crash_user`.
   * **Error rate** runs `SELECT interval_start, status, SUM(records)` on `logs_rollup`. Because thousands of raw events per 10-second window and status collapse into a single pre-aggregated row at ingestion time, query-time work drops to summing a tiny table (p95 latency: **15 ms**).
   * **Crash report** runs `SELECT interval_start, crash_user AS user_id, SUM(records)` on `logs_rollup` with `WHERE crash_user != ''` and `HAVING SUM(records) > 2`. Both the expensive regex evaluation and the per-user grouping happen once at write time, while the inverted index on `crash_user` skips non-crash rows (`crash_user = ''`) without scanning values (p95 latency: **29 ms**).

### Rejected alternative: Indexes on `logs` only (Alternative A)
* **Why rejected:** Adding an inverted index (`severity`, `status`, `user_id`) and Lucene text index (`content`) directly on the raw `logs` table speeds up *finding* rows for the crash report, because `TEXT_MATCH(content, 'crash')` avoids scanning 2.1 million strings. However, as noted in the lecture (*"What an index can and cannot do"*), indexes only locate matching rows—they do **not** precompute counts. The **Error rate** panel has no `WHERE` filter and still has to scan and aggregate millions of raw rows on every refresh (`2,071,200` records touched per query, violating the **SCALES** limit of 1,000,000 records and causing CPU contention across the 50 screens as the log grows). Moving aggregation to write time via `logs_rollup` solves both panels and keeps query cost proportional to the number of groups rather than total log volume.

*(Note: A Star-Tree index on `logs` was also less ideal than `logs_rollup` because Star-Tree indexes are only built when a 100,000-row segment is sealed, leaving consuming segments unaggregated, whereas `logs_rollup` aggregates immediately in memory upon ingestion.)*

### Cost and schema evolution
* **Storage & Ingestion Cost:** Pinot consumes the `logs` Kafka topic twice.
  * `logs` stores **2,311,200 rows** (**441 MB** across sealed segments).
  * `logs_rollup` compresses those 2.31 million events into **16,199 rows** (0 MB in sealed segments so far, since none of the 4 partitions has reached the 100,000-row flush threshold).
* **Handling a new panel next month (e.g., crashes of *any* severity):**
  * **Short-term / Ad-hoc (within 5 s):** The query can be run immediately against the raw `logs` table (`WHERE REGEXP_LIKE(content, '(?i)crash')`), meeting the **New questions** requirement without modifying any table.
  * **Long-term / High-refresh dashboard panel:** Because ingestion transforms and rollup dimensions are fixed at write time (existing rows in `logs_rollup` only store `crash_user` for `High`/`Critical` severities and discard `severity` for non-severe crashes), supporting 50 screens refreshing every 5 s would require adding `severity` (or a broader `any_crash_user` column) to `ROLLUP_SCHEMA` and recreating/backfilling `logs_rollup` from the Kafka topic.

---

## 2. Inside Pinot

### Work reduction and query execution plan (`ui-stats.png` & `ui-plan.png`)
Comparing the **Error rate** panel in the Pinot Query Console (`ui-stats.png`) against the unindexed example:
* **Records read (`numDocsScanned`):** Dropped from **2,071,200** (and 2,311,200 after live ingestion) to **16,199**—over **127× fewer documents scanned** (well below the 1,000,000-record scaling limit).
* **Values read to aggregate (`numEntriesScannedPostFilter`):** Dropped from **4,142,400** to **48,597** (3 columns × 16,199 rows), reducing aggregation work by **~85×**.
* **Query latency (`timeUsedMs`):** Dropped from **59 ms** (alone, and >5,000 ms under load) to **3 ms** in the Query Console.

In `EXPLAIN PLAN FOR` (`ui-plan.png`), reading from the bottom up:
1. `FILTER_MATCH_ENTIRE_SEGMENT` matches all pre-aggregated documents in each consuming segment of `logs_rollup` (no `WHERE` clause is needed).
2. `DOC_ID_SET` and `PROJECT(records, status, interval_start)` fetch only the three rollup columns.
3. `GROUP_BY(groupKeys:interval_start, status, aggregations:sum(records))` merges partial counts per segment, followed by `COMBINE_GROUP_BY` and `BROKER_REDUCE(limit:100000)` at the broker. All heavy work already happened during ingestion when `logs_rollup` collapsed raw records into `records` counts.

### Kafka offset tracking (`ui-segment.png`)
Pinot does not use Kafka consumer groups to track progress. Instead, each segment stores its exact partition offset boundaries directly in its segment metadata (`ui-segment.png`, segment `logs__0__0__20261212T2057Z`):
* `"segment.realtime.startOffset": "0"`
* `"segment.realtime.endOffset": "100000"`
* `"segment.realtime.status": "DONE"`

When Pinot restarts, it reads the `endOffset` of the last sealed (`DONE`) segment per partition from Zookeeper/controller metadata and resumes consuming Kafka from that offset, rebuilding any unsealed (`IN_PROGRESS`) consuming segment from the last checkpoint. This corresponds to **Architecture B (storing state/offsets alongside the committed output data in the sink/lake metadata)** from Exercise 7, eliminating external offset stores and preventing duplicate ingestion on restart.

### Late records without watermarks vs. Exercise 8
* **Why no watermark is needed:** In Exercise 8 (streaming push), Spark Structured Streaming had to decide *when a 10-second window was complete* so it could emit a final alert, requiring a watermark to balance completeness against latency. In Exercise 9 (real-time OLAP pull), Pinot never "closes" an interval. Every incoming record—whether on time or 30 seconds late—is immediately assigned its event-time bucket (`round("timestamp", 10000)`) and placed into a queryable consuming segment (and rolled up in `logs_rollup`). When a screen refreshes, Pinot queries *all* segments currently in the table, naturally incorporating late records into past intervals.
* **The cost compared with Exercise 8:** In Exercise 8, each micro-batch computed the window aggregation **once** and pushed the small result. In Pinot's pull model, **every refresh of every screen re-executes the query** (10 queries/s per panel across 50 screens), trading continuous query-time CPU and storage for pre-aggregated tables/indexes in exchange for zero-delay late-record updates and the ability to answer ad-hoc queries on raw data.

---

## 3. Output of `check_all`

```text
tables logs, logs_rollup created; Pinot reads the topic `logs` (2,191,200 records) into them
  ...   0 s  records read: logs: 50,914, logs_rollup: starting
  ...  16 s  records read: logs: 400,000, logs_rollup: 777,460
  ...  31 s  records read: logs: 800,000, logs_rollup: 1,742,015
  ...  46 s  records read: logs: 1,212,833, logs_rollup: 2,191,200
  ... all of the topic read after 65 s
   70 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
  120 s  450 dashboard refreshes done; waiting for the last answers
  130 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,191,200 records before the check) into logs, logs_rollup in 65 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           148 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 18 ms · p95 29 ms             MET
    time per answer alone (one query, nothing else running) 104 ms
  error rate: time per answer, 50 screens refreshing        p50 8 ms · p95 15 ms              MET
    time per answer alone (one query, nothing else running) 15 ms

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   12,097                            MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           12,097
    values read to count them (aggregate)                   36,291
  error rate: records touched per query                     12,362                            MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           12,362
    values read to count them (aggregate)                   37,086

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.0 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  148 of 148 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       11 ms                             MET
  which IP addresses caused the most vulnerability alerts?  973 ms                            MET

COST: what the tables store
  logs: rows                                                2,311,200
  logs: size of its sealed segments                         441 MB
  logs_rollup: rows                                         16,199
  logs_rollup: size of its sealed segments                  none sealed yet

RESULT: fast · scales · fresh · correct · new questions answered
```