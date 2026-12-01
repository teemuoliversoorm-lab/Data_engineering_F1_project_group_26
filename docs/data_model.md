# OpenF1 field mapping and known limitations

How raw OpenF1 fields become the warehouse's field names (see
`01_ingestion/openf1.py:adapt()` and `02_dbt/models/silver/`).

## Field mapping

| Warehouse field | OpenF1 source |
|---|---|
| `DriverId` | `openf1:` + normalized `drivers.full_name` (no immutable id exists) |
| `TeamId` | `openf1:` + normalized `drivers.team_name` |
| `LapTime`, `Q1`/`Q2`/`Q3` | seconds converted to an ISO-8601 duration, e.g. `92.5` → `PT92.5S` |
| `GridPosition` | `starting_grid.position`; null if no grid row exists |
| `Position` (session result) | numeric `session_result.position`, or null with `PositionStatusCode` set for a textual code (`DNF`, `DSQ`, ...) |
| `Status` | `session_result.dsq`/`dns`/`dnf` booleans first (`Disqualified`/`Did not start`/`Did not finish`); a numeric `Position` otherwise means `Finished`. OpenF1 can give `position: null` for a DSQ/DNF/DNS *instead of* a string code, so the boolean flags must be checked, not just `Position`. |
| `ClassificationAvailable` | `true` if the driver has an actual `session_result` row; `false` if they only appear in `laps` (e.g. retired before classification) |
| `Position` (lap) | **approximate** — see below |

## Bronze source traceability

`bronze.openf1_sessions` stores one row per season, round and session type
with the upstream `meeting_key`, `session_key`, and the original decoded
OpenF1 records in `endpoint_records`. It includes the meeting and its
session records, laps, classifications and driver records. Race batches
also include position samples. The starting-grid responses are keyed by
the requested session ID, including any qualifying-session fallback. An empty
array records a request that returned no records. For example, Baku 2025
qualifying can have empty laps and populated classifications.

The existing `source_record` columns in `bronze.laps` and
`bronze.session_results` hold the adapted records that Silver reads. On a
successful load, the original and adapted records are committed together.
To inspect an archived meeting and its source IDs, query PostgreSQL:

```sql
SELECT season, round_number, session_type, meeting_key, session_key,
       endpoint_records -> 'meetings' AS meeting_records
FROM bronze.openf1_sessions
WHERE meeting_key = 1308;
```

To archive previously loaded sessions, run the backfill command. The first
example selects the 2026 meeting whose OpenF1 circuit label is Kuala Lumpur.
The second processes every loaded session still missing its archive.

```sh
docker compose run --rm pipeline -m ingestion.cli backfill-source-records --season 2026 --round 16
docker compose run --rm pipeline -m ingestion.cli backfill-source-records
```

The command re-ingests each session with the records currently available from
OpenF1, so source corrections can change the adapted rows. It checks the
stored event and session dates before replacing a batch. Each completed
session commits independently. Rerun the command to resume after a failure.
Run `f1_ingestion` afterward to rebuild Gold and refresh DuckDB.

## Known limitations

- **OpenF1 blocks ALL requests (even for past seasons) while any F1 session is
  live.** Every endpoint returns `401 Unauthorized` with
  `"Live F1 session in progress. Global API access (including past sessions)
  is restricted to authenticated users until the session ends."` This is not
  a bug in this pipeline — `ingestion/openf1.py` surfaces it as
  `SourceUnavailableError` and the affected task simply fails and can be
  retried once the session ends (practice/qualifying/race weekends are the
  main windows this happens). Airflow's task retries (2, with a 2-minute
  delay) may not be enough to outlast a full session; re-trigger manually
  afterward if a scheduled run fails for this reason.
- **Lap-end position is approximate.** OpenF1 has no per-lap position field.
  The pipeline takes the most recent `position` sample at or before each lap's
  end time (`PositionMethod: nearest_sample_at_or_after_lap_end`). This is
  good enough for business question 4 (lap-1 leader) but is not an exact
  official classification.
- **Driver/team IDs are name-derived**, not immutable OpenF1 ids. A name or
  team-branding change between seasons would need a manual alias — not
  currently handled.
- **`TrackStatus` is always null** — OpenF1 doesn't expose it on the `laps`
  endpoint used here.
- **`CountryCode` is null for every 2025+ driver.** OpenF1's `/drivers`
  endpoint stopped returning driver country codes from the 2025 season
  onward — every driver row in 2025/2026 sessions comes back with
  `"country_code": null` (verified against the live API; 2023/2024 sessions
  still return codes like `NED`, `MON`, `THA`). Our bronze rows therefore
  carry `CountryCode: null`, so `gold.dimdriver.countrycode` is null across
  the board. If codes are ever needed, pull them manually from a
  2024-or-earlier OpenF1 session (a driver's license nationality rarely
  changes), or backfill once OpenF1 restores the field upstream.
- **`PositionStatusCode` is always null in our data.** It is meant to hold
  OpenF1's raw classification code (`RT`, `DNF`, `DSQ`, ...) for cases where
  `session_result.position` arrives as a string, but OpenF1 represents
  non-finishers in 2025+ sessions with `dnf`/`dns`/`dsq` boolean flags and a
  null or numeric `position` instead — so the column stays null throughout.
  The outcome is still recorded in `Status`/`resultstatus`, derived from
  those flags. Left in place deliberately: if OpenF1 resumes sending string
  codes, `openf1.py`'s mapping will populate it again with no downstream
  changes needed.
- **Baku 2025 qualifying has no lap data.** OpenF1's `laps` endpoint always
  returns 404 for it, but `session_result` is published (positions and pole
  winner). `KNOWN_MISSING_LAPS` in `01_ingestion/quality.py` lets exactly this
  session load with zero laps; for every other session, empty laps is still an
  error. The available qualifying positions and times come from the
  classifications endpoint.
- **Qualifying time comparisons can cross stages.** `QualifyingGapToPole` in
  gold compares `coalesce(Q3, Q2, Q1)` for both drivers; if one reached Q3 and
  the other was eliminated in Q1, the gap reflects different track conditions.
  `SameStageComparison` in `factdrivereventresult` flags this.
- **A tiny number of classified finishers have no numeric position at all**
  (`Status: Finished`, `Position: null`) — OpenF1 itself never published one
  for them (e.g. Albon at the 2026 Barcelona GP, Stroll at the 2026 Australian
  GP, both very recent races at the time of writing). Not fixable on our side;
  `FinishPosition` stays null for these rows and `ResultStatus` still records
  that they finished.
- **The weekly DAG never re-fetches a session already in bronze.**
  `plan_sessions` skips any `(season, round, session_type)` already present,
  so a scheduled run only costs API calls for genuinely new rounds. This
  means a later OpenF1 correction to an already-loaded session (e.g. a
  classification fix) won't be picked up automatically. Force a refresh of a
  specific session with the CLI: `ingestion.cli ingest --season ... --round
  ... --session ... --cutoff ...` (it always re-extracts and re-loads).
