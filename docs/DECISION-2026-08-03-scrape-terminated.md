# DECISION: daily scrape terminated, 2026-08-03

**Status: STOPPED. Nothing is crawling. This is deliberate and it is reversible.**

Requested by Travis on 2026-08-03 after a thermal alert led to a review of the
daily run. Recorded here so the next session picks up the state rather than
rediscovering it.

## What was changed

The user crontab entry was **commented out, not deleted**:

```
# TERMINATED 2026-08-03 by request. See docs/DECISION-2026-08-03-scrape-terminated.md
# 0 4 * * * /usr/bin/flock -n /tmp/bcn-scrape.lock /mnt/projects/dev/barcelona-re/scheduled_scrape.sh >> /mnt/projects/dev/barcelona-re/logs/cron.log 2>&1
```

Nothing else was touched. No data was deleted, no table was compacted, no code
was modified. A crontab backup from immediately before the change is at
`~/.config/crontab.backup-2026-08-03`.

**To resume:** uncomment that one line. Read the "before you resume" section
first, because resuming as-is will repeat the problem below.

## Why

The 2026-08-03 run finished at 09:27 having written roughly 200 GB to
`/mnt/projects` in five and a half hours. That is not a data volume problem, it
is write amplification.

### Root cause

`agents/graph.py:197`

```python
tbl.merge_insert("observation_id").when_matched_update_all()
   .when_not_matched_insert_all().execute(data)
```

`merge_insert` matches against the **entire** table on every commit and rewrites
any fragment containing a match, so each commit costs O(whole table) and emits
one fragment the size of the whole dataset. Observed on 2026-08-03, one rewrite
roughly every 2.2 minutes:

```
09:03:08  3.33 GB     09:12:29  3.41 GB     09:19:08  3.47 GB
09:05:25  3.35 GB     09:14:40  3.43 GB     09:21:15  3.50 GB
09:07:57  3.37 GB     09:16:51  3.45 GB
09:10:11  3.39 GB
```

Each of those carries roughly 20 to 30 MB of genuinely new rows. That is about
180x amplification.

The periodic `tbl.optimize()` at `agents/graph.py:204` does **not** address this.
It merges many small fragments; this failure produces one enormous fragment per
commit. The existing comment above it documents an earlier, different problem
(fragment sprawl at 19k rows) that was correctly fixed.

### The fix is narrow

`observation_id = sha256(source | listing_id | observed_at)` (`agents/normalise.py:159`,
`agents/schema.py:28`). **The date is in the key**, so a match is only ever
possible within the same `observed_at`. The idempotency the merge buys, a re-run
converging instead of doubling, only needs today's rows.

Scoping the merge to the current `observed_at` makes it O(today) instead of
O(everything) and preserves that guarantee exactly. This has NOT been done yet.

### Supporting evidence

Run duration, from `logs/schedule.log`:

| date | duration |
|---|---|
| Jul 29 to Aug 1 | about 31 min each |
| Aug 2 | 6 h 04 m |
| Aug 3 | 5 h 27 m |

Two things changed at once on Aug 2 and both are real. Coverage per run went
from about 10.6k to about 35k observations a day, and the merge cost scales
badly on top of that larger input.

Disk and endurance at time of writing:

- `/mnt/projects` 738G used of 916G, **85%, 132 GB free**
- `listing_observation.lance` **207 GB**, 3,618 data fragments, 3,703 manifest versions
- nvme1n1 has written **10.5 TB in 338 power on hours**, about 31 GB/h sustained

**The disk risk is why this could not wait.** The next 04:00 run would have
wanted a similar couple of hundred GB of transient fragments against 132 GB free.

## The data is fine

This is important: the problem is wasted storage, not lost, stale or corrupt
data. All of the following was verified on 2026-08-03, not assumed.

- `listing_observation`: **184,708 rows, 184,708 distinct `observation_id`, 0 duplicates** (full scan)
- 35,068 new observations landed on 2026-08-03 before the stop
- `listings_fact`: rebuilt 09:27 on 2026-08-03, **14,918 rows, keys unique**, from 165,151 observations
- The 19,557 row gap between the two is the archival idealista load, see commit `6eb8708`
- The BRI webapp serves live and correct data at `bri.realtimedata.ai`

Roughly 200 GB of the 207 GB table is superseded fragments and retained versions.
Compaction would reclaim it **without touching a single row**. That has not been
run: it is destructive-adjacent on a shared lakehouse table and is the owner's
call.

## Also found, not acted on

**1,415 listings are invisible in the app because they cannot be priced.**
`webapp/data.py:991` `_scope()` filters `listings_fact` from 14,918 down to the
13,439 the Sourcing page shows. The arithmetic closes exactly:

| filter | rows |
|---|---|
| total | 14,918 |
| out of scope type (garage, parking, trastero, land, solar) | -2 |
| **`price_per_m2` <= 1000 or missing** | **-1,415** |
| `price_per_m2` >= 20000 | -47 |
| `built_m2` <= 20 or missing | -15 |
| shown | 13,439 |

That 1,415 is 95% of the drop and it is **not junk stock**: 1,020 flats, 127
houses, 60 penthouses, 56 piso, 22 studios. Either price or `built_m2` is
failing to parse for about 9.5% of inventory. Worth checking whether it is
concentrated in one portal, because that would be a single selector fix.

**`bri-webapp.service` is `inactive (dead)` since 2026-07-29 19:55** (SIGTERM).
What actually serves port 8500 is a manually launched `python app.py` from
`/home/deathstar/reversing/bri/.venv`. The site is up but is not under systemd
supervision, so nothing restarts it if that process dies, and `systemctl status`
reports dead while the site is fine. The unit is still `enabled`, so a reboot
would start it and produce two candidates for port 8500.

**The 86 C thermal alert that started all this was not a real overheat.** The
drive's own counters read `Warning Comp. Temperature Time: 0` and
`Critical Comp. Temperature Time: 0` across all 338 power on hours, against
declared limits of 82 C and 85 C. Those counters demonstrably work on this
hardware, nvme0 shows 1. `nvme-temp-alert.py` alerts on
`max(Composite, Sensor 1, Sensor 2)` and Sensor 2 on this drive runs about 8 C
above composite. The composite never crossed 82 C. No throttling occurred.

## Before you resume

In this order:

1. **Compact `listing_observation`** and clean old versions. Reclaims about
   200 GB. Take a row count before and after and confirm it is unchanged at
   184,708. Needs an explicit go from Travis: shared lakehouse table.
2. **Scope the `merge_insert` to the current `observed_at`** at
   `agents/graph.py:197`, otherwise the table re-inflates on the first run back.
3. **Re-enable the cron** and watch a single run: expect the duration to return
   to roughly 30 min at the old coverage, longer at the current 35k/day.

Independent of the above, and safe to do at any time: investigate the 1,415
unpriced listings, and reconcile the running webapp process with its systemd unit.

## Context

Travis has a Barcelona real estate meeting in the week of 2026-08-10 per session
notes. Confirm that date before treating it as a deadline. The data currently in
the app is complete and current as of 2026-08-03 09:27, so a pause in crawling
does not degrade what is on screen, it only stops the price-change time series
from extending.

**Confirmed by Travis on 2026-08-03, after the stop: the BRI app does not need
data updates right now. Do NOT treat resuming the scrape as urgent or re-enable
it on your own initiative.** It stays off until he asks for it. The price-change
series is the product differentiator long term, so it should not be forgotten
either, but there is no deadline on it and no reason to rush the fixes above.

Nothing is growing while the scrape is off, so the 85% disk figure is now static
rather than climbing. The roughly 200 GB of superseded fragments can be reclaimed
whenever convenient; it is no longer a race against the next 04:00 run.
