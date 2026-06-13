# Real-Time Patient Monitoring with Spark Structured Streaming

## Project Overview

This project implements **Scenario B: Hospital Patient Monitoring** using `Spark` Structured Streaming.

The pipeline calculates the average heart rate of each patient in the 2 min tumbling window. A clinical alert is produce when the same patient's average heart rate exceeds **100 (bpm) in two consecutive times of 2 min windows**.

The project uses:

- 10,000 patient records + 10 simulated patients
- A local TCP socket
- `Spark` Structured Streaming
- Event-time processing
- 5 min watermark
- 2 min tumbling windows

------

## Project Structure

```text
Spark-Real-Time-Patient-Monitoring/
├── data/
│   ├── patients_data_with_alerts.xlsx
│   └── prepared_batches/
├── screenshots/
│   ├── clinical_alert.png
│   └── socket_streaming.png
├── prepare_data.py
├── simulate_stream.py
├── streaming_job.py
├── requirements.txt
├── .gitignore
└── README.md
```

------

## Data Preparation

The original Excel dataset does not contain a usable event-time sequence, and each original patient number appears as a separate record.

To simulate a real-time patient-monitoring stream:

- The first 10,000 records are used.
- The records are repeatedly assigned to ten simulated patients, from `P001` to `P010`.
- Consecutive events are assigned timestamps one second apart.
- Each simulated patient receives approximately one reading every ten seconds.
- The data is divided into 20 CSV files containing 500 rows each.

The prepared CSV files are used by the socket simulator.

------

## Requirements

The project was tested with:

```text
Ubuntu 22.04 on WSL 2
Python 3.10
OpenJDK 17
PySpark 3.5.7
```

The Python dependencies are listed in `requirements.txt`:

```text
pyspark==3.5.7
pandas
openpyxl
```

------

## How to Run the Project

All commands must be run from the project root directory.

The project root directory is the folder containing:

```text
prepare_data.py
simulate_stream.py
streaming_job.py
requirements.txt
README.md
data/
```

------

## 1. Open WSL in the Project Folder

### Recommended method

1. Open the `Spark-Real-Time-Patient-Monitoring` folder in Windows File Explorer.
2. Click the File Explorer address bar.
3. Type:

```text
wsl
```

1. Press Enter.

A WSL terminal should open directly inside the project folder.

Confirm the location:

```bash
pwd
ls
```

The output of `ls` must include:

```text
prepare_data.py
simulate_stream.py
streaming_job.py
requirements.txt
data
```

If these files are not displayed, the terminal is not in the correct project directory.

------

## 2. First-Time Setup

Create a virtual environment:

```bash
python3 -m venv .venv
```

Activate the virtual environment:

```bash
source .venv/bin/activate
```

After activation, the terminal should begin with:

```text
(.venv)
```

Install the project dependencies:

```bash
python -m pip install -r requirements.txt
```

The required packages are:

```text
pyspark==3.5.7
pandas
openpyxl
```

------

## 3. Prepare the Dataset

Place the Excel dataset at:

```text
data/patients_data_with_alerts.xlsx
```

Run:

```bash
python prepare_data.py
```

The script creates:

```text
20 CSV files
500 rows per file
10,000 total records
```

The generated files are stored in:

```text
data/prepared_batches/
```

The preparation script only needs to be run again if the dataset or generated batch files are changed.

------

## 4. Run the Streaming Application

Two WSL terminals must be opened in the same project folder.

### Terminal 1 — Start the Socket Server

Open the project folder in File Explorer, type `wsl` in the address bar, and press Enter.

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Start the socket simulator:

```bash
python simulate_stream.py
```

Wait until the following message appears:

```text
Waiting for Spark to connect...
```

Keep this terminal open.

------

### Terminal 2 — Start Spark Structured Streaming

Open the project folder in File Explorer again, type `wsl` in the address bar, and press Enter.

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Set `Spark` to use the local loopback address:

```bash
export SPARK_LOCAL_IP=127.0.0.1
```

Start the `Spark `application:

```bash
python streaming_job.py
```

After `Spark` connects, Terminal 1 begins sending the 10,000 records.

Terminal 2 eventually displays:

```text
CLINICAL ALERT
The patient's average heart rate exceeded 100 bpm
in two consecutive 2-minute windows.
```

------

## 5. Stop the Application

The socket simulator stops automatically after all 10,000 records have been sent.

The `Spark `application continues waiting for new data.

Press:

```text
Ctrl+C
```

in Terminal 2 to stop `Spark`.

------

## Quick Re-run

After the environment and prepared data already exist:

### Terminal 1

```bash
source .venv/bin/activate
python simulate_stream.py
```

### Terminal 2

```bash
source .venv/bin/activate
export SPARK_LOCAL_IP=127.0.0.1
python streaming_job.py
```

Both terminals must be opened from the project folder.

------

## Alert Condition

The pipeline first calculates the average heart rate for every patient in each 2 min window.

An elevated window is defined as:

```text
Average heart rate > 100 bpm
```

A final clinical alert is produced when:

```text
The previous window average is greater than 100 bpm
AND
The current window average is greater than 100 bpm
AND
The window start times are exactly 120 seconds apart
```

The alert name is:

```text
SUSTAINED_HIGH_HR
```

------

## Why a Tumbling Window Was Chosen

A 2 min tumbling window divides the stream into fixed, non-overlapping periods.

For example:

```text
10:00:00–10:02:00
10:02:00–10:04:00
10:04:00–10:06:00
```

Each heart-rate reading belongs to exactly one window.

This makes it possible to calculate one average heart rate for each patient during every 2 min period and to clearly compare two consecutive windows.

Using two consecutive window averages also avoids generating a clinical alert from only one temporary heart-rate spike.

------

## State

The window aggregation requires to retain state because `Spark` must retain the running sum and count of the heart-rate readings for each patient while a 2 min window is still open.

Some windows span records sent from multiple source CSV batches. For example, when each CSV contains 500 one-second records, the window covering records 481–600 begins while one source batch is being sent and finishes after records from the next source batch arrive.

The pipeline also needs access to the previous elevated window for each patient so that it can determine whether two windows are consecutive and whether both average heart-rate values exceed 100 bpm.

The watermark is used to determine when late data is no longer expected and when old window state can be removed.

------

## Watermark

The pipeline uses:

```python
.withWatermark("event_time", "5 minutes")
```

The watermark allows `Spark` to accept late events while preventing old window state from being stored forever.

Although the simulated data is sent in timestamp order, the watermark is included to satisfy the event-time streaming requirement and to demonstrate state cleanup.

------

## Screenshots

### Socket Streaming

![Socket streaming simulation](screenshots/socket_streaming.png)

### Clinical Alert

![Clinical alert output](screenshots/clinical_alert.png)
