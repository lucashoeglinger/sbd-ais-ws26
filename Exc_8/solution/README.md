# Exercise 8: The crash report, live

## 1. My decision: architecture B (alert early, correct later)

One Spark stream, watermark 30 s, output mode `update`:

```python
def start_query():
    records = read_stream().withWatermark("event_time", "30 seconds")
    return write_alerts(crash_report(records), mode="update")
```

**Why.** The on-call engineer needs an alert within 20 s of the interval's end; the operations team needs late
records (up to 30 s) included. In A the two needs collide: an alert in `append` mode is written only when the
watermark has passed the interval, so with a 30 s watermark every alert comes at least 30 s after the interval
ends (limit: 20 s). The example with a 5 s watermark is fast but drops late records (87.3 % correct rows in the
example run). In B the alert does not wait for the watermark, because `update` writes a row as soon as it
exists, i.e. at the 3rd crash. The watermark of 30 s only decides how long Spark keeps an interval's count, so
late crashes still update it. One stream is enough; C would add the lake, a batch job and `ops_report()`.

**What it costs.**
- **Nobody waits in the stream, but the readers have to work.** `crash_alerts` contains several messages per
  problem: updates (a late crash changed the count) and repeats (a micro-batch written again after the crash).
  831 messages for 651 problems in my run. The pager must take the first message per key and the operations
  team the last one (`ops_view`). A reader that does neither gets duplicates or old counts.
- **The report is provisional for 30 s.** A count is final only when the watermark has passed the interval's
  end (about 30 s after it). Until then the operations team may see a count that is still going to change.
- **Alerts and report can differ in the count, not in the problem.** The pager sees the first count (e.g. 3), the
  report the final one (e.g. 4): 168 updates in my run. Both read the same topic, so they cannot disagree about
  which problems exist (651 of 651 paged, 651 of 651 correct), unlike in C, where the alerts and the batch
  report are two separate computations.
- **The p95 margin is small (17.4 s vs 20 s)**; see section 2.

## 2. My query in Spark

**How it runs.** Spark reads the topic `logs` in micro-batches: each one takes the records that arrived since the
previous one, updates the count per (10-second interval, user), writes the changed rows with count > 2 to
`crash_alerts`, and notes in the *checkpoint* that it is done. A new micro-batch starts as soon as the previous
one finishes. The *state* is the table of counts per interval and user; the *watermark* (highest event time seen
minus 30 s) tells Spark when an interval's state can be dropped.

### Restart: what the checkpoint reused (`ui-runs.png`)

![runs](ui-runs.png)

Both runs have the **same ID** (`63e3b0de-...`) and **different Run IDs**: the restart is a new run of the same
query. The checkpoint gave it back:
- the query ID itself;
- **where it stopped**: the second run did not start at `latest` but continued the batch numbering (first run
  ended at batch 52, second run's latest batch is 156, i.e. about 104 further batches in its 84 s, about 0.8 s
  each) and re-did the last unfinished batch;
- the **state** (the open intervals' counts) and the watermark, so the counts of the intervals that were
  running during the crash were not lost: 651 of 651 rows correct.

The FAILED run's Error column is the simulated crash (Py4JException).

The checkpoint and Exercise 7. Spark plans the offset range of a micro-batch first, writes to Kafka, and only then marks the batch as done. A crash between the write and the mark means the same range is written again: at least once, with repeats (12 in my run: same key, same count).

This is Architecture A (state file) of Exercise 7: the data is written first and the position is saved afterwards, in a separate step. A crash between the two leaves the old position, so the next run writes the same range again (the dual-write problem). It is not Architecture B: there the data and the position become visible in one atomic step (the rename), but Kafka cannot commit a write and the checkpoint together. The repeat is harmless here for the same reason as in Architecture C (duplicates are removed when reading): a repeat is identical (same key, same count), so ops_view (latest per key) is unaffected and the pager ignores it.

### Alert delay (`ui-delay.png`)

![delay](ui-delay.png)

- **Batch Duration**: mostly 0.6–0.9 s (the tooltip: `addBatch` 734 ms of it). The input rate (1,973 records/s)
  is matched by the processing rate (2,036/s), so the query keeps up and batches run back to back. A micro-batch
  adds only about 1–2 s to an alert (waiting for the running batch plus its own).
- **Global Watermark Gap**: flat at about 30 s, as set. In `update` mode this does **not** delay alerts; in
  `append` mode (A) it would, because a row is released only when the watermark passes the interval.
- **Delay measured**: p50 −0.8 s (most problems are paged before the interval is over, at the 3rd crash),
  **p95 17.4 s**. The slow tail has a different cause than Spark: a problem whose **3rd crash is itself a late
  record** can only be paged when that record arrives, up to 30 s late. The query cannot alert on a record it
  has not received. So the delay is set by the data (lateness) and by the 1–2 s of the micro-batch, not by
  the watermark.

### State (`ui-state.png`)

![state](ui-state.png)

- **Keeps**: about 2,000–2,600 state rows (a sawtooth) and 0.6–0.8 MB. The state holds a count per
  (interval, user) for every user with at least one severe crash, not only for the problems (the filter
  `crash_count > 2` comes after the aggregation). Each interval has about 600 rows, and an interval stays for
  its 10 s plus the 30 s of watermark: about 4 intervals at a time.
- **Removes**: the spikes of about 600 *Removed State Rows* every 10 s: when the watermark passes an interval's
  end, its state is dropped and its count is final.
- **Loses**: **0** *Late Rows Dropped By Watermark*. With a watermark equal to the maximum lateness no late
  record found its interval already closed. That is why the report is 100 % correct. With the example's 5 s
  watermark a late crash would find the state gone and be dropped (55 missing problems in the example run).

## 3. The pager

In my run the pager ignored 180 of 831 messages:
- **12 repeats**: the micro-batch that had been written but not yet noted in the checkpoint when the query
  crashed was written again after the restart (same key, same count);
- **168 updates**: a late crash raised the count of a problem already alerted (e.g. 3 to 4). This is
  the price of B: it alerts at the 3rd crash and corrects later.

Without the `if` the on-call engineer would get 831 pages for 651 problems: 12 identical duplicates and 168
second pages for problems they already know about. A page is meant to be one per problem, so the `if`
(first message per key wins) is part of what B asks of its readers.

## 4. Output of `check_all`

```
    1 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   46 s  the query stopped right after writing alerts (simulated crash)
   48 s  query restarted from its checkpoint
  131 s  260,000 records written (13,015 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,015 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 651 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 -0.8 s · p95 17.4 s       MET
    (negative: paged before the interval was over)
  problems paged                                        651 of 651 (100.0 %)
  messages in crash_alerts → pages                      831 → 651
    ignored: repeats (written again after the restart)  12
    ignored: updates (a new count, same problem)        168

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             651 of 651 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 17.4 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```
