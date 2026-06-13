from pathlib import Path

import pandas as pd

# =========================
# Configuration
INPUT_FILE = Path("data/patients_data_with_alerts.xlsx")
OUTPUT_DIR = Path("data/prepared_batches")

NUMBER_OF_ROWS = 10_000
NUMBER_OF_PATIENTS = 10
BATCH_SIZE = 500

START_TIME = pd.Timestamp("2026-01-01 10:00:00")
EVENT_INTERVAL_SECONDS = 1


# =========================
# Prepare 10,000 events
def main() -> None:
    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Input file not found: {INPUT_FILE.resolve()}"
        )

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Remove files from an earlier run.
    for old_file in OUTPUT_DIR.glob("batch_*.csv"):
        old_file.unlink()

    df = pd.read_excel(INPUT_FILE, nrows=NUMBER_OF_ROWS)

    required_columns = {
        "Patient Number",
        "Heart Rate (bpm)",
    }
    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {sorted(missing_columns)}"
        )
    # Only Re-organize as 4 parameter: Event id, Patient Number, Enent time, and Heart Rate (bpm)
    source = df[
        ["Patient Number", "Heart Rate (bpm)"]
    ].copy()

    source["Patient Number"] = pd.to_numeric(
        source["Patient Number"], errors="coerce"
    )
    source["Heart Rate (bpm)"] = pd.to_numeric(
        source["Heart Rate (bpm)"], errors="coerce"
    )

    source = source.dropna().reset_index(drop=True)

    if len(source) < NUMBER_OF_ROWS:
        raise ValueError(
            f"Only {len(source)} valid rows were found; "
            f"{NUMBER_OF_ROWS} are required to create exactly "
            "20 files of 500 rows."
        )

    source = source.iloc[:NUMBER_OF_ROWS].copy()

    result = pd.DataFrame()

    # The original patient number is preserved as an event identifier.
    result["event_id"] = source["Patient Number"].astype(int)

    # For stream simulation, the records are reassigned cyclically to
    # ten simulated ICU patients. 
    # Each simulated patient therefore receives one reading every ten seconds.
    result["patient_id"] = [
        f"P{(index % NUMBER_OF_PATIENTS) + 1:03d}"
        for index in range(NUMBER_OF_ROWS)
    ]

    # Add event-time timestamps one second apart.
    result["event_time"] = [
        START_TIME
        + pd.Timedelta(
            seconds=index * EVENT_INTERVAL_SECONDS
        )
        for index in range(NUMBER_OF_ROWS)
    ]

    result["heart_rate"] = (
        source["Heart Rate (bpm)"].astype(int)
    )

    result["event_time"] = (
        result["event_time"]
        .dt.strftime("%Y-%m-%d %H:%M:%S")
    )

    if len(result) % BATCH_SIZE != 0:
        raise ValueError(
            "NUMBER_OF_ROWS must be divisible by BATCH_SIZE."
        )

    number_of_batches = len(result) // BATCH_SIZE

    for batch_index in range(number_of_batches):
        start_index = batch_index * BATCH_SIZE
        end_index = start_index + BATCH_SIZE

        batch = result.iloc[start_index:end_index]
        output_file = (
            OUTPUT_DIR / f"batch_{batch_index + 1:03d}.csv"
        )

        batch.to_csv(output_file, index=False)

        print(
            f"Created {output_file} with {len(batch)} rows "
            f"({batch['event_time'].iloc[0]} to "
            f"{batch['event_time'].iloc[-1]})"
        )

    print()
    print("Data preparation completed.")
    print(f"Total rows: {len(result)}")
    print(f"Simulated patients: {NUMBER_OF_PATIENTS}")
    print(f"Rows per CSV file: {BATCH_SIZE}")
    print(f"Number of CSV files: {number_of_batches}")
    print(
        "Each patient receives one reading every "
        f"{NUMBER_OF_PATIENTS * EVENT_INTERVAL_SECONDS} seconds."
    )


if __name__ == "__main__":
    main()
