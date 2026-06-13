import csv
import json
import socket
import time
from pathlib import Path
from typing import Dict, Iterator


# Configuration: input folder, socket address, and sending speed
SOURCE_DIR = Path("data/prepared_batches")

HOST = "127.0.0.1"
PORT = 9999

ROW_DELAY_SECONDS = 0.01
BATCH_DELAY_SECONDS = 1.0


# Read one CSV file and convert each row into a streaming event
def read_batch(batch_file: Path) -> Iterator[Dict[str, object]]:
    with batch_file.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as csv_file:
        reader = csv.DictReader(csv_file)

        required_columns = {
            "event_id",
            "patient_id",
            "event_time",
            "heart_rate",
        }

        # Validate the CSV structure
        if reader.fieldnames is None:
            raise ValueError(
                f"No CSV header found in {batch_file}"
            )

        missing_columns = (
            required_columns - set(reader.fieldnames)
        )

        if missing_columns:
            raise ValueError(
                f"{batch_file} is missing columns: "
                f"{sorted(missing_columns)}"
            )
        # Return each row as one event
        for row in reader:
            yield {
                "event_id": int(row["event_id"]),
                "patient_id": row["patient_id"],
                "event_time": row["event_time"],
                "heart_rate": int(row["heart_rate"]),
            }


# Start the local TCP socket server and send all prepared batches
def main() -> None:
    # Check the prepared data folder
    if not SOURCE_DIR.exists():
        raise FileNotFoundError(
            f"Prepared batch folder not found: "
            f"{SOURCE_DIR.resolve()}"
        )

    batch_files = sorted(
        SOURCE_DIR.glob("batch_*.csv")
    )

    # Confirm that all 20 batch files exist
    if len(batch_files) != 20:
        raise ValueError(
            f"Expected 20 CSV files, but found "
            f"{len(batch_files)}. Run prepare_data.py first."
        )

    print(f"Found {len(batch_files)} batch files.")
    print(f"Starting socket server on {HOST}:{PORT}")
    print("Waiting for Spark to connect...")
    print()
    # Create the socket server
    with socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    ) as server_socket:
        server_socket.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_REUSEADDR,
            1,
        )
        server_socket.bind((HOST, PORT))
        server_socket.listen(1)

        # Wait for Spark to connect
        connection, address = server_socket.accept()

        with connection:
            connection.setsockopt(
                socket.IPPROTO_TCP,
                socket.TCP_NODELAY,
                1,
            )

            print(
                f"Spark connected from "
                f"{address[0]}:{address[1]}"
            )
            print()

            total_sent = 0

            try:
                # Send the 20 CSV files in order
                for batch_number, batch_file in enumerate(
                    batch_files,
                    start=1,
                ):
                    rows_sent = 0

                    for record in read_batch(batch_file):
                        # Convert the event to JSON and send it to Spark
                        message = (
                            json.dumps(
                                record,
                                ensure_ascii=False,
                                separators=(",", ":"),
                            )
                            + "\n"
                        )

                        connection.sendall(
                            message.encode("utf-8")
                        )

                        rows_sent += 1
                        total_sent += 1

                        if ROW_DELAY_SECONDS > 0:
                            time.sleep(ROW_DELAY_SECONDS)

                    print(
                        f"Sent batch {batch_number:02d}/20: "
                        f"{batch_file.name} "
                        f"({rows_sent} rows, "
                        f"{total_sent} total)"
                    )

                    if BATCH_DELAY_SECONDS > 0:
                        time.sleep(BATCH_DELAY_SECONDS)
            # Stop cleanly if Spark disconnects
            except (
                BrokenPipeError,
                ConnectionResetError,
                ConnectionAbortedError,
            ):
                print()
                print(
                    "Spark disconnected before all records "
                    "were sent."
                )
                return

    print()
    print("Socket streaming simulation completed.")
    print(f"Total records sent: {total_sent}")


if __name__ == "__main__":
    main()
