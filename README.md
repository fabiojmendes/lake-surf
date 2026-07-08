# NOAA Buoy to InfluxDB Line Protocol

This project contains a Python script managed with `uv` to parse real-time meteorological buoy data from the NOAA National Data Buoy Center (NDBC) and format it as InfluxDB Line Protocol.

This is especially useful for surfers, windsurfers, or sailors tracking lake/ocean conditions (e.g., wind speed, wave height, periods, temperatures) to predict surf sessions.

## Features

- **Deduplication State**: Automatically tracks the latest timestamp processed per buoy using a local state file (`.state.json`). It will only generate new Line Protocol events when a new hourly report is available.
- **Daemon Mode**: Run continuously in a loop at a configurable interval (defaults to 10 minutes).
- **Multi-station support**: Monitor multiple buoys simultaneously.
- **Robust Parsing**: Dynamically maps header columns and skips missing (`MM`) values.
- **InfluxDB Integration**: Uploads formatted line protocol directly to InfluxDB v2, or outputs to stdout.
- **TOML Configuration**: Conveniently managed via a `config.toml` file.
- **Zero-setup dependency management**: Ready to run with `uv`.

---

## Getting Started

### 1. Installation

This project uses `uv` for project management. Install it first (if you haven't already):

```bash
# macOS/Linux
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Sync the virtual environment and dependencies:

```bash
uv sync
```

### 2. Configuration

Create or modify `config.toml` in the project root directory. The script supports both InfluxDB 1.x and 2.x APIs.

#### InfluxDB 2.x Configuration (Default)
```toml
# List of NOAA buoy station IDs to monitor
stations = ["45139", "45140"]

# Daemon configuration
daemon = true
interval_seconds = 600  # Default 10 minutes

# State tracking file to prevent duplicates
state_file = ".state.json"

[influxdb]
api_version = "2.x"  # Optional, defaults to "2.x"
url = "http://localhost:8086"
token = "YOUR_INFLUXDB_TOKEN"
org = "your-org"
bucket = "lakesurf"
measurement = "buoy"

# Set to true to print Line Protocol to stdout instead of sending to InfluxDB
stdout_only = true
```

#### InfluxDB 1.x Configuration
```toml
# List of NOAA buoy station IDs to monitor
stations = ["45139", "45140"]

# Daemon configuration
daemon = true
interval_seconds = 600

# State tracking file to prevent duplicates
state_file = ".state.json"

[influxdb]
api_version = "1.x"
url = "http://localhost:8086"
database = "lakesurf"    # Required Database name
username = "admin"       # Optional
password = "password"    # Optional
measurement = "buoy"

stdout_only = true
```

---

## Usage

### Single-Run Mode
If `daemon = false` in `config.toml`, running the script performs a single poll and exits:
```bash
uv run parse_buoy.py
```

To run in single-run mode even if `daemon = true` is configured in TOML, you can override it using the `--no-daemon` CLI configuration (or simply run without daemon logic):
*(Note: Use `--daemon` or configure `daemon = false` accordingly)*.

### Daemon Mode
To start the daemon:
```bash
uv run parse_buoy.py --daemon
```

You can customize the polling interval using CLI arguments:
```bash
# Poll every 5 minutes (300 seconds)
uv run parse_buoy.py --daemon --interval 300
```

To stop the daemon, send a `Ctrl+C` interrupt signal.

### Docker Mode

You can build and run this application inside a Docker container targeting Python 3.14.

#### 1. Build the Docker Image
To build the image:
```bash
docker build -t lakesurf-buoy-parser .
```

#### 2. Run the Container
To run the container as a daemon (using the default `config.toml` copied during the build):
```bash
docker run -d --name lakesurf-daemon lakesurf-buoy-parser
```

#### 3. Custom Configuration and Persistent State
If you want to use a custom `config.toml` from your host system or ensure that the deduplication state file (`.state.json`) is persistent across container restarts, mount them as volumes:
```bash
docker run -d \
  --name lakesurf-daemon \
  -v $(pwd)/config.toml:/app/config.toml \
  -v $(pwd)/.state.json:/app/.state.json \
  lakesurf-buoy-parser
```

#### 4. Run One-off Commands
You can also pass arguments directly to the container to show help or run one-off commands:
```bash
docker run --rm lakesurf-buoy-parser --help
```

---

## Scheduling Execution (Cron Job Alternative)

If you prefer to run the script via `cron` instead of as a long-running daemon:
1. Set `daemon = false` in your `config.toml`.
2. Open your crontab editor:
   ```bash
   crontab -e
   ```
3. Add a line to run the script periodically (the `.state.json` file ensures that duplicate records will not be sent to InfluxDB):
   ```text
   */10 * * * * cd /Users/fabio/Development/LakeSurf && /usr/local/bin/uv run parse_buoy.py >> /var/log/buoy_parser.log 2>&1
   ```
   *(Make sure to replace `/usr/local/bin/uv` with the actual path to your `uv` binary)*.

---

## Grafana Dashboard

We have included a pre-configured dashboard JSON file: **[buoy_dashboard.json](file:///Users/fabio/Development/LakeSurf/buoy_dashboard.json)**.

### How to Import:
1. Open your Grafana instance.
2. Navigate to **Dashboards** -> **New** -> **Import**.
3. Copy the contents of `buoy_dashboard.json` or upload the file.
4. Select your InfluxDB (1.x) datasource when prompted.
5. Choose the buoy station using the template dropdown variable (e.g. `45139` or `45140`).

---

## Example InfluxQL Queries (InfluxDB 1.x)

If you wish to build custom panels, use InfluxQL queries:

### Wave Height (ft) & Period (s) Time Series
```sql
SELECT mean("wave_height_ft") AS "Wave Height (ft)", mean("wave_period_dominant") AS "Wave Period (s)" 
FROM "buoy" 
WHERE ("station" = '$station') AND $timeFilter 
GROUP BY time($__interval) fill(none)
```

### Wind Speed & Gusts (kts) Time Series
```sql
SELECT mean("wind_speed_kts") AS "Wind Speed (kts)", mean("wind_gust_kts") AS "Wind Gust (kts)" 
FROM "buoy" 
WHERE ("station" = '$station') AND $timeFilter 
GROUP BY time($__interval) fill(none)
```

### Air vs Water Temperature (°C) Time Series
```sql
SELECT mean("air_temp") AS "Air Temp (°C)", mean("water_temp") AS "Water Temp (°C)" 
FROM "buoy" 
WHERE ("station" = '$station') AND $timeFilter 
GROUP BY time($__interval) fill(none)
```

