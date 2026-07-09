#!/usr/bin/env python3
"""
NOAA Buoy Data to InfluxDB Line Protocol Daemon

This script fetches real-time buoy data from the NOAA National Data Buoy Center (NDBC),
parses key meteorological and wave parameters, and formats them into InfluxDB Line Protocol.
It supports state tracking (deduplication) to only process new data points, and can
be run as a daemon periodically.
"""

import argparse
import datetime
import json
import logging
import os
import sys
import time
import tomllib

import httpx

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stderr)]
)

# NOAA measurement column mapping to InfluxDB fields
FIELD_MAP = {
    "WDIR": "wind_direction",        # degT
    "WSPD": "wind_speed",            # m/s
    "GST": "wind_gust",              # m/s
    "WVHT": "wave_height",           # m
    "DPD": "wave_period_dominant",   # sec
    "APD": "wave_period_average",    # sec
    "MWD": "wave_direction",         # degT
    "PRES": "pressure",              # hPa
    "ATMP": "air_temp",              # degC
    "WTMP": "water_temp",            # degC
}

def load_config(config_path: str) -> dict[str, object]:
    """Loads configuration from TOML file."""
    if not os.path.exists(config_path):
        logging.error(f"Configuration file not found: {config_path}")
        sys.exit(1)
    
    try:
        with open(config_path, "rb") as f:
            return tomllib.load(f)
    except Exception as e:
        logging.error(f"Failed to parse TOML configuration: {e}")
        sys.exit(1)

def load_state(state_file_path: str) -> dict[str, int]:
    """Loads the last processed timestamps for each buoy station."""
    if not os.path.exists(state_file_path):
        logging.info(f"No state file found at '{state_file_path}'. Starting fresh.")
        return {}
    try:
        with open(state_file_path, "r") as f:
            state_data_raw = json.load(f)  # type: ignore
            if not isinstance(state_data_raw, dict):
                return {}
            state_dict: dict[str, object] = {str(k): v for k, v in state_data_raw.items()}  # type: ignore
            result: dict[str, int] = {}
            for k, v in state_dict.items():
                if isinstance(v, (int, float, str)):
                    result[k] = int(v)
            return result
    except Exception as e:
        logging.warning(f"Failed to load state file '{state_file_path}': {e}. Starting fresh.")
        return {}

def save_state(state_file_path: str, state: dict[str, int]) -> None:
    """Saves the last processed timestamps atomically to prevent corruption."""
    try:
        temp_path = state_file_path + ".tmp"
        with open(temp_path, "w") as f:
            json.dump(state, f, indent=2)
        os.replace(temp_path, state_file_path)
    except Exception as e:
        logging.error(f"Failed to write state file '{state_file_path}': {e}")

def fetch_buoy_data(station_id: str) -> str | None:
    """Fetches real-time buoy data from NOAA NDBC."""
    url = f"https://www.ndbc.noaa.gov/data/realtime2/{station_id}.txt"
    logging.info(f"Fetching data for station {station_id} from {url}")
    
    try:
        response = httpx.get(url, timeout=15.0)
        _ = response.raise_for_status()
        return response.text
    except httpx.HTTPStatusError as e:
        logging.error(f"HTTP error fetching station {station_id}: {e.response.status_code}")
    except Exception as e:
        logging.error(f"Error connecting to NOAA for station {station_id}: {e}")
    return None

def degrees_to_compass(deg: float) -> str:
    """Converts wind direction degrees (0-360) to a 16-point compass direction."""
    directions = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE", "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"]
    idx = int((deg + 11.25) / 22.5) % 16
    return directions[idx]

def parse_buoy_data(
    station_id: str, data_text: str, measurement: str, min_timestamp_ns: int, display_name: str | None = None
) -> tuple[list[str], int | None]:
    """
    Parses raw NOAA buoy file and returns:
    - list of InfluxDB Line Protocol strings
    - maximum timestamp (ns) parsed in this batch (or None if no new data)
    """
    lines = data_text.strip().split("\n")
    if len(lines) < 3:
        logging.warning(f"Station {station_id} returned empty or invalid data format.")
        return [], None
    
    # Header is the first line
    header_line = lines[0]
    headers = [h.strip() for h in header_line.lstrip("#").split()]
    
    # Resolve indices for timestamps
    def get_col_index(possible_names: list[str]) -> int | None:
        for name in possible_names:
            if name in headers:
                return headers.index(name)
        return None
    
    year_idx = get_col_index(["YY", "YYYY", "yr"])
    month_idx = get_col_index(["MM", "mo"])
    day_idx = get_col_index(["DD", "dy"])
    hour_idx = get_col_index(["hh", "hr"])
    minute_idx = get_col_index(["mm", "mn"])
    
    if year_idx is None or month_idx is None or day_idx is None or hour_idx is None:
        logging.error(f"Failed to locate time columns in NOAA header for station {station_id}.")
        return [], None
    
    # Map field columns to their indices
    field_indices: dict[str, int] = {}
    for col_name, field_name in FIELD_MAP.items():
        if col_name in headers:
            field_indices[field_name] = headers.index(col_name)
    
    protocol_lines: list[str] = []
    max_timestamp_ns = None
    
    # Skip header and unit description lines
    for line_num, line in enumerate(lines, 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        
        parts = line.split()
        if len(parts) < len(headers):
            # Row has missing fields at the end or is malformed
            continue
        
        try:
            # Parse datetime
            year_val = parts[year_idx]
            year = int(year_val)
            if len(year_val) == 2:
                year += 2000  # Handle two-digit year just in case
            
            month = int(parts[month_idx])
            day = int(parts[day_idx])
            hour = int(parts[hour_idx])
            minute = int(parts[minute_idx]) if minute_idx is not None else 0
            
            # NOAA data is always in UTC
            dt = datetime.datetime(year, month, day, hour, minute, tzinfo=datetime.timezone.utc)
            timestamp_ns = int(dt.timestamp() * 1_000_000_000)
        except (ValueError, IndexError) as e:
            logging.warning(f"Line {line_num} format error parsing time: {e}")
            continue
        
        # Deduplication check: skip if this measurement timestamp has already been processed
        if timestamp_ns <= min_timestamp_ns:
            continue
        
        # Extract fields
        fields: dict[str, float | str] = {}
        for field_name, idx in field_indices.items():
            if idx >= len(parts):
                continue
            val_str = parts[idx]
            if val_str.upper() == "MM":
                # 'MM' represents missing measurement in NOAA real-time files
                continue
            
            try:
                # Store numeric fields
                fields[field_name] = float(val_str)
            except ValueError:
                continue
        
        # Perform conversions to standard surf metrics
        if "wave_height" in fields:
            wave_height = fields["wave_height"]
            if isinstance(wave_height, (int, float)):
                fields["wave_height_ft"] = round(wave_height * 3.28084, 2)
        if "wind_speed" in fields:
            wind_speed = fields["wind_speed"]
            if isinstance(wind_speed, (int, float)):
                fields["wind_speed_kts"] = round(wind_speed * 1.94384, 2)
        if "wind_gust" in fields:
            wind_gust = fields["wind_gust"]
            if isinstance(wind_gust, (int, float)):
                fields["wind_gust_kts"] = round(wind_gust * 1.94384, 2)
        if "wind_direction" in fields:
            wind_direction = fields["wind_direction"]
            if isinstance(wind_direction, (int, float)):
                fields["wind_direction_compass"] = degrees_to_compass(wind_direction)
        
        if not fields:
            # No valid metrics in this row
            continue
        
        # Update the maximum timestamp processed for this station
        if max_timestamp_ns is None or timestamp_ns > max_timestamp_ns:
            max_timestamp_ns = timestamp_ns
        
        # Escape tag values per InfluxDB spec
        def escape_tag(val: str) -> str:
            return val.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ")
            
        # Construct tags
        tag_parts = [f"station={escape_tag(station_id)}"]
        if display_name:
            tag_parts.append(f"alias={escape_tag(display_name)}")
        tag_str = ",".join(tag_parts)
        
        # Construct InfluxDB line protocol with string formatting rules
        field_parts: list[str] = []
        for k, v in fields.items():
            if isinstance(v, str):
                field_parts.append(f'{k}="{v}"')
            else:
                field_parts.append(f'{k}={v}')
        field_str = ",".join(field_parts)
        line_protocol = f"{measurement},{tag_str} {field_str} {timestamp_ns}"
        protocol_lines.append(line_protocol)
    
    # Reverse lines so they are returned in chronological order (oldest to newest)
    protocol_lines.reverse()
    return protocol_lines, max_timestamp_ns

def write_to_influx(influx_config: dict[str, object], lines: list[str]) -> None:
    """Sends the formatted lines to InfluxDB (supports both v1 and v2 APIs)."""
    api_version = str(influx_config.get("api_version", "2.x"))
    url = str(influx_config.get("url", "http://localhost:8086")).rstrip("/")
    
    headers: dict[str, str] = {}
    params: dict[str, str] = {"precision": "ns"}
    
    if api_version == "1.x":
        write_url = f"{url}/write"
        db = influx_config.get("database") or influx_config.get("db")
        if not isinstance(db, str):
            logging.error("InfluxDB 1.x requires 'database' or 'db' to be configured.")
            sys.exit(1)
        params["db"] = db
        
        # Authentication (optional)
        username = influx_config.get("username")
        password = influx_config.get("password")
        if isinstance(username, str) and isinstance(password, str):
            params["u"] = username
            params["p"] = password
            
    else:  # Default to 2.x
        write_url = f"{url}/api/v2/write"
        token = influx_config.get("token")
        org = influx_config.get("org")
        bucket = influx_config.get("bucket")
        
        if not isinstance(token, str) or not isinstance(org, str) or not isinstance(bucket, str):
            logging.error("InfluxDB 2.x requires 'token', 'org', and 'bucket' to be configured.")
            sys.exit(1)
            
        headers["Authorization"] = f"Token {token}"
        params["org"] = org
        params["bucket"] = bucket
        
    headers["Content-Type"] = "text/plain; charset=utf-8"
    body = "\n".join(lines) + "\n"
    
    try:
        response = httpx.post(write_url, params=params, headers=headers, content=body, timeout=15.0)
        _ = response.raise_for_status()
        dest = influx_config.get("bucket") or influx_config.get("database") or influx_config.get("db")
        dest_str = str(dest) if dest is not None else "unknown"
        logging.info(f"Successfully wrote {len(lines)} points to InfluxDB ({api_version}) target '{dest_str}'.")
    except httpx.HTTPStatusError as e:
        logging.error(f"HTTP error writing to InfluxDB: {e.response.status_code} - {e.response.text}")
        sys.exit(1)
    except Exception as e:
        logging.error(f"Connection failure posting data to InfluxDB: {e}")
        sys.exit(1)

def run_once(config: dict[str, object], state: dict[str, int], state_file_path: str | None) -> bool:
    """Executes a single check, formats new measurements, outputs/writes them, and updates state."""
    stations_config = config.get("stations", [])
    stations_dict: dict[str, str | None] = {}
    
    if isinstance(stations_config, dict):
        stations_config_dict: dict[str, object] = {str(k): v for k, v in stations_config.items()}  # type: ignore
        for k, v in stations_config_dict.items():
            if v is None or isinstance(v, str):
                stations_dict[k] = v
    elif isinstance(stations_config, list):
        stations_config_list: list[object] = [item for item in stations_config]  # type: ignore
        for s in stations_config_list:
            if isinstance(s, str):
                stations_dict[s] = None
    else:
        logging.error("Invalid 'stations' format in TOML configuration (must be a list or table).")
        sys.exit(1)
        
    influx_config_raw = config.get("influxdb", {})
    influx_config: dict[str, object] = {}
    if isinstance(influx_config_raw, dict):
        influx_config_dict: dict[str, object] = {str(k): v for k, v in influx_config_raw.items()}  # type: ignore
        for k, v in influx_config_dict.items():
            influx_config[k] = v
        
    stdout_only = bool(config.get("stdout_only", False)) or bool(influx_config.get("stdout_only", False))
    measurement = str(influx_config.get("measurement", "buoy"))
    
    all_lines: list[str] = []
    new_state = state.copy()
    
    for station_id, display_name in stations_dict.items():
        data_text = fetch_buoy_data(station_id)
        if not data_text:
            continue
        
        min_timestamp_ns = state.get(station_id, 0)
        lines, max_ts = parse_buoy_data(
            station_id=station_id,
            data_text=data_text,
            measurement=measurement,
            min_timestamp_ns=min_timestamp_ns,
            display_name=display_name
        )
        
        if lines:
            all_lines.extend(lines)
            if max_ts is not None:
                new_state[station_id] = max(new_state.get(station_id, 0), max_ts)
            logging.info(f"Parsed {len(lines)} new lines for station {station_id}")
            
    if not all_lines:
        logging.info("No new data points found.")
        return False
        
    # Determine output destination
    if stdout_only:
        logging.info("Writing Line Protocol to stdout:")
        print("\n".join(all_lines))
    else:
        api_version = str(influx_config.get("api_version", "2.x"))
        if api_version == "1.x":
            db = influx_config.get("database") or influx_config.get("db")
            if not isinstance(db, str):
                logging.warning("InfluxDB 1.x config missing required 'database' or 'db'. Defaulting to stdout.")
                print("\n".join(all_lines))
            else:
                write_to_influx(influx_config, all_lines)
        else:
            required_keys = ["url", "token", "org", "bucket"]
            missing_keys = [k for k in required_keys if not isinstance(influx_config.get(k), str)]
            
            if missing_keys:
                logging.warning(
                    f"InfluxDB 2.x config missing required key(s): {', '.join(missing_keys)}. Defaulting to stdout."
                )
                print("\n".join(all_lines))
            else:
                write_to_influx(influx_config, all_lines)
            
    # Save the updated state to file
    if state_file_path:
        save_state(state_file_path, new_state)
        # Update the reference dictionary in-place
        state.clear()
        state.update(new_state)
        
    return True

def main() -> None:
    parser = argparse.ArgumentParser(description="NOAA Buoy to InfluxDB Line Protocol Daemon")
    _ = parser.add_argument(
        "--config", "-c", default="config.toml", help="Path to TOML configuration file (default: config.toml)"
    )
    _ = parser.add_argument(
        "--daemon", "-d", action="store_true", default=None, help="Run as a daemon loop (overrides TOML config)"
    )
    _ = parser.add_argument(
        "--interval", "-i", type=int, default=None, help="Daemon poll interval in seconds (overrides TOML config)"
    )
    args = parser.parse_args()
    
    # Load settings
    args_dict: dict[str, object] = vars(args)  # type: ignore
    config_val = args_dict.get("config")
    config_path = str(config_val) if isinstance(config_val, str) else "config.toml"
    config = load_config(config_path)
    
    # Resolve daemon configuration
    daemon_val = args_dict.get("daemon")
    daemon_enabled = bool(config.get("daemon", False))
    if daemon_val is not None:
        daemon_enabled = bool(daemon_val)
        
    # Resolve interval configuration (default: 600s / 10 minutes)
    interval_val = config.get("interval_seconds", 600)
    interval_seconds = int(interval_val) if isinstance(interval_val, (int, float, str)) else 600
    
    cmd_interval = args_dict.get("interval")
    if cmd_interval is not None:
        interval_seconds = int(cmd_interval) if isinstance(cmd_interval, (int, float, str)) else interval_seconds
        
    # Resolve state file path
    state_file = config.get("state_file")
    state_file_path = str(state_file) if isinstance(state_file, str) else None
    
    # Load state
    state = load_state(state_file_path) if state_file_path else {}
    
    if daemon_enabled:
        logging.info(f"Starting daemon loop. Monitoring interval: {interval_seconds}s.")
        try:
            while True:
                _ = run_once(config, state, state_file_path)
                logging.info(f"Sleeping for {interval_seconds}s...")
                time.sleep(interval_seconds)
        except KeyboardInterrupt:
            logging.info("Daemon execution interrupted. Exiting.")
    else:
        # Single execution
        _ = run_once(config, state, state_file_path)

if __name__ == "__main__":
    main()
