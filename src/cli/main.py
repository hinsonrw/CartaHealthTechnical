import argparse
import json
import sys
from typing import Dict

import httpx


BASE_URL = "http://localhost:8000"


def fetch_download_ids(client: httpx.Client, export_id: str) -> list[str]:
    """
    Fetch the list of download IDs for a given export.
    """
    url = f"{BASE_URL}/api/export/{export_id}"
    resp = client.get(url)
    if resp.status_code == 404:
        raise SystemExit(f"Export '{export_id}' not found on server.")
    resp.raise_for_status()

    data = resp.json()
    try:
        return [str(did) for did in data["data"]["download_ids"]]
    except (KeyError, TypeError) as exc:
        raise SystemExit(f"Unexpected response format from {url}: {data}") from exc


def process_download(
    client: httpx.Client,
    export_id: str,
    download_id: str,
    patient_counts: Dict[str, Dict[str, int]],
    totals: Dict[str, int],
) -> None:
    """
    Stream a single download's CSV data and update the aggregate counters.

    We only care about `patient_id` and `event_type`:
      - patient_counts[patient_id][event_type] += 1
      - totals[event_type] += 1
    """
    url = f"{BASE_URL}/api/export/{export_id}/{download_id}/data"
    print(f"\n→ Starting download {download_id} for export '{export_id}'...")
    row_count = 0
    
    # stream=True equivalent in httpx: use .stream context manager
    with client.stream("GET", url) as resp:
        resp.raise_for_status()

        # iter_lines() yields complete text lines without trailing newline
        line_iter = resp.iter_lines()

        # Skip header: patient_id,event_time,event_type,value
        try:
            next(line_iter)
        except StopIteration:
            # Empty response; nothing to do
            return

        for line in line_iter:
            if not line:
                continue  # skip blank lines if any
            row_count += 1
            # CSV is simple and controlled:
            # patient_id,event_time,event_type,value
            parts = line.split(",")
            if len(parts) != 4:
                # In a real system, you might log or count malformed rows.
                # For this assessment, we fail fast to surface issues.
                raise SystemExit(f"Malformed CSV line in download {download_id!r}: {line!r}")

            patient_id, _event_time, event_type, _value = parts

            # Per-patient counts
            per_patient = patient_counts.setdefault(patient_id, {})
            per_patient[event_type] = per_patient.get(event_type, 0) + 1

            # Global totals
            totals[event_type] = totals.get(event_type, 0) + 1
            if row_count % 250_000 == 0:
                print(f"   Processed {row_count} rows...")


def process_export(export_id: str) -> dict:
    """
    Process all downloads for a single export and return the final JSON structure.

    Output shape:
    {
      "patients": {
        "P001": {
          "heart_rate": 1520,
          "spo2": 1470
        },
        ...
      },
      "totals": {
        "heart_rate": 8000,
        "spo2": 6000
      }
    }
    """
    patient_counts: Dict[str, Dict[str, int]] = {}
    totals: Dict[str, int] = {}

    # One client reused for all requests (connection pooling)
    with httpx.Client(timeout=60.0) as client:
        download_ids = fetch_download_ids(client, export_id)

        if not download_ids:
            # No downloads at all; still return a valid JSON structure.
            return {"patients": {}, "totals": {}}

        for download_id in download_ids:
            process_download(client, export_id, download_id, patient_counts, totals)

    return {"patients": patient_counts, "totals": totals}


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Process mock healthcare exports from the local server and output "
            "aggregated record counts as JSON."
        )
    )
    parser.add_argument(
        "export_id",
        choices=["demo", "small", "large"],
        help="Which export to process.",
    )
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args(sys.argv[1:])

    result = process_export(args.export_id)

    # Pretty-print JSON to stdout
    json.dump(result, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
