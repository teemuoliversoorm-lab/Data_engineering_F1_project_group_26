"""CLI entry points, used for manual debugging outside Airflow."""

import argparse
import json
from datetime import datetime, timezone

from ingestion.extract import extract_session
from ingestion.load_bronze import initialize_database, load_session
from ingestion.openf1 import OpenF1Client, schedule
from ingestion.quality import KNOWN_MISSING_LAPS, DataQualityError, check_dataset


def load_checked_session(payload, connection=None):
    meta = payload["metadata"]
    batch = (meta["season"], meta["round_number"], meta["session_type"])
    check_dataset("laps", payload["laps"], allow_empty=batch in KNOWN_MISSING_LAPS)
    check_dataset("session_results", payload["session_results"])
    return load_session(payload, connection)


def backfill_source_records(season=None, round_number=None):
    """Re-ingest already-loaded batches that are missing their OpenF1 archive."""
    import psycopg

    client = OpenF1Client()
    cutoff = datetime.now(timezone.utc).date().isoformat()
    with psycopg.connect("", autocommit=True) as connection:
        batches = connection.execute(
            """SELECT b.season, b.round_number, b.session_type,
                      array_agg(DISTINCT b.metadata->>'event_date'),
                      array_agg(DISTINCT b.metadata->>'session_date')
               FROM bronze.session_results AS b
               LEFT JOIN bronze.openf1_sessions AS a USING (season, round_number, session_type)
               WHERE a.session_key IS NULL
                 AND (%(season)s::integer IS NULL OR b.season = %(season)s)
                 AND (%(round)s::integer IS NULL OR b.round_number = %(round)s)
               GROUP BY b.season, b.round_number, b.session_type
               ORDER BY b.season, b.round_number, b.session_type""",
            {"season": season, "round": round_number},
        ).fetchall()

        for year, number, session_type, event_dates, session_dates in batches:
            payload = extract_session(year, number, session_type, cutoff, client=client)
            metadata = payload["metadata"]
            if event_dates != [metadata["event_date"]] or session_dates != [metadata["session_date"]]:
                raise DataQualityError(
                    f"{year} round {number} {session_type}: current OpenF1 dates "
                    f"{metadata['event_date']}, {metadata['session_date']} differ from "
                    f"the loaded event dates {event_dates} and session dates {session_dates}"
                )
            result = load_checked_session(payload, connection)
            print(
                f"Archived {year} round {number} {session_type} "
                f"(meeting {metadata['meeting_key']}, session {metadata['session_key']}): "
                f"{result['rows']['laps']} laps, {result['rows']['session_results']} results",
                flush=True,
            )
    return {"status": "backfill_complete", "sessions_archived": len(batches)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init-db")
    commands.add_parser("schedule").add_argument("--season", type=int, required=True)
    ingest = commands.add_parser("ingest", help="extract, check and load one session")
    ingest.add_argument("--season", type=int, required=True)
    ingest.add_argument("--round", dest="round_number", type=int, required=True)
    ingest.add_argument("--session", dest="session_type", choices=["Q", "R"], required=True)
    ingest.add_argument("--cutoff", required=True, help="Exclusive UTC date, YYYY-MM-DD")
    backfill = commands.add_parser("backfill-source-records", help="re-ingest loaded sessions missing original OpenF1 records")
    backfill.add_argument("--season", type=int)
    backfill.add_argument("--round", dest="round_number", type=int)
    args = vars(parser.parse_args())
    command = args.pop("command")

    if command == "schedule":
        _, races = schedule(OpenF1Client(), args["season"])
        result = [{"round": number, "session_key": row["session_key"], "country": row["country_name"],
                   "date_start": row["date_start"]} for number, row in enumerate(races, 1)]
    elif command == "init-db":
        import psycopg
        with psycopg.connect("") as connection:
            initialize_database(connection)
        result = {"status": "initialized"}
    elif command == "backfill-source-records":
        if args["round_number"] is not None and args["season"] is None:
            backfill.error("--round requires --season")
        result = backfill_source_records(**args)
    else:  # ingest
        result = load_checked_session(extract_session(**args))
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
