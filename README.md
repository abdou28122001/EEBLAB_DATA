# ThingsBoard Multi-Device Telemetry Exporter

A Streamlit app for exporting telemetry data from ThingsBoard with:

- ✅ Multi-device selection
- ✅ Auto-determined chunk size based on time range
- ✅ No practical export limit (internal pagination)
- ✅ Clean CSV output with formatted timestamps
- ✅ Parallel fetching with ThreadPoolExecutor
- ✅ Progress tracking with ETA

## Usage

1. Enter your ThingsBoard URL and credentials
2. Select devices and telemetry keys
3. Choose your time range
4. Click "Start Export"

## Configuration

Default ThingsBoard URL: `http://192.168.9.103:9090`
Timezone: `Africa/Casablanca`

## Deployment

This app is designed to be deployed on Streamlit Cloud.
