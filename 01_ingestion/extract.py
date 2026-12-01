"""Extract one OpenF1 session (laps + session_results), ready for loading
into bronze.

Returns the rows directly instead of writing files to disk -- the Airflow
DAG passes the result from task to task through XCom (see 00_dags/f1_ingestion.py).
"""

from datetime import date, datetime, timezone

from ingestion.openf1 import OpenF1Client, adapt, parse_timestamp, schedule
from ingestion.quality import KNOWN_MISSING_LAPS, DataQualityError, validate_parameters

SESSION_NAMES = {"Q": "Qualifying", "R": "Race"}


def extract_session(season, round_number, session_type, cutoff, client=None):
    config = validate_parameters(season, [round_number], [session_type], cutoff)
    season, round_number = config["season"], config["rounds"][0]
    client = client or OpenF1Client()

    sessions, races = schedule(client, season)
    if round_number > len(races):
        raise DataQualityError(f"OpenF1 has no race calendar entry for {season} round {round_number}")
    race = races[round_number - 1]

    meeting_key = race["meeting_key"]
    meeting_sessions = [row for row in sessions if row["meeting_key"] == meeting_key]
    matches = [row for row in meeting_sessions
               if row["session_name"] == SESSION_NAMES[session_type] and not row.get("is_cancelled")]
    if len(matches) != 1:
        raise DataQualityError(f"OpenF1 session missing or ambiguous: {season}/{round_number}/{session_type}")
    session = matches[0]

    end_date = parse_timestamp(session["date_end"]).date()
    if end_date >= date.fromisoformat(cutoff) or end_date >= datetime.now(timezone.utc).date():
        raise DataQualityError(f"{season}/{round_number}/{session_type}: session not before cutoff/completed day")

    meetings = client.get("meetings", meeting_key=meeting_key)
    meeting = meetings[0]
    key = session["session_key"]

    # Laps may be empty only for sessions listed in KNOWN_MISSING_LAPS; the
    # results below are still loaded for them.
    raw_laps = client.get("laps", allow_empty=(season, round_number, session_type) in KNOWN_MISSING_LAPS,
                          session_key=key)
    raw_results = client.get("session_result", session_key=key)
    drivers = client.get("drivers", session_key=key)
    records = {
        "meetings": meetings,
        "sessions": meeting_sessions,
        "laps": raw_laps,
        "session_result": raw_results,
        "drivers": drivers,
    }

    grid, positions = [], []
    if session_type == "R":
        positions = client.get("position", session_key=key, allow_empty=True)
        grid = client.get("starting_grid", session_key=key, allow_empty=True)
        grid_by_session = {str(key): grid}
        if not grid:
            # Some OpenF1 historical grids are attached to the qualifying session instead.
            qualifying = [row for row in meeting_sessions
                          if row["session_name"] == "Qualifying" and not row.get("is_cancelled")]
            if len(qualifying) == 1:
                grid_key = qualifying[0]["session_key"]
                grid = client.get("starting_grid", session_key=grid_key, allow_empty=True)
                grid_by_session[str(grid_key)] = grid
        records.update(position=positions, starting_grid=grid_by_session)

    datasets = adapt(session_type, raw_laps, raw_results, drivers, grid, positions)
    return {
        "metadata": {
            "season": season, "round_number": round_number, "session_type": session_type,
            "cutoff": cutoff, "provider": "OpenF1",
            "meeting_key": meeting_key, "session_key": key,
            "event_name": meeting["meeting_name"], "country": meeting["country_name"],
            "circuit_name": meeting["circuit_short_name"],
            "session_date": parse_timestamp(session["date_start"]).date().isoformat(),
            "event_date": parse_timestamp(race["date_start"]).date().isoformat(),
        },
        "laps": datasets["laps"],
        "session_results": datasets["session_results"],
        "openf1_records": records,
    }
