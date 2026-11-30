# macOS MQTT System Monitor

A small Python daemon for macOS that samples system activity, packages each
sample as a JSON object, and publishes it to an MQTT broker on another computer.

It monitors:

- CPU usage (%)
- CPU frequency (MHz)
- CPU power draw (W)
- RAM usage (%)
- Network throughput (bytes/second, per interface and total)
- CPU temperature (°C)

The broker, credentials, topics, update interval, and CPU sensor source are
all defined in [`config.yaml`](config.yaml).

## Files

| File | Purpose |
| --- | --- |
| [`system_monitor.py`](system_monitor.py) | The monitor and MQTT publisher |
| [`config.yaml`](config.yaml) | Broker, publish targets, interval, and sensor settings |
| [`requirements.txt`](requirements.txt) | Python dependencies |
| [`com.example.macos-mqtt-monitor.plist`](com.example.macos-mqtt-monitor.plist) | Optional LaunchAgent to run at login |

## Requirements

- macOS 12 or newer (Apple Silicon and Intel; macmon is tested on macOS 14+)
- Python 3.10 or newer
- An MQTT broker reachable from the Mac (Mosquitto, EMQX, Home Assistant, etc.)
- Optional CPU telemetry helper:
  - Apple Silicon: [`macmon`](https://github.com/vladkens/macmon) (`brew install macmon`) — temperature, frequency, and power
  - Intel: [`osx-cpu-temp`](https://formulae.brew.sh/formula/osx-cpu-temp) (`brew install osx-cpu-temp`) — temperature only

## Setup

```sh
cd macos-mqtt-monitor

python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Edit `config.yaml` and set at least:

- `mqtt.host` and `mqtt.port`: the destination broker
- `mqtt.username` / `mqtt.password` if your broker requires authentication
- `publish.targets`: the topics you want to publish to
- `monitor.interval_seconds`: how often to sample and publish
- `monitor.cpu.method`: optional CPU telemetry source (`auto` is recommended)

Then validate and test:

```sh
chmod +x system_monitor.py
chmod 600 config.yaml          # if it contains a password
./system_monitor.py --check-config
./system_monitor.py --once --dry-run   # print one JSON sample; no MQTT
./system_monitor.py --once             # publish one sample and exit
./system_monitor.py                    # run continuously (Ctrl-C to stop)
```

The dry-run output is indented JSON on stdout, so it can be piped to `jq`:

```sh
./system_monitor.py --once --dry-run | jq .
```

## Configuration

### Broker

```yaml
mqtt:
  host: "192.168.1.50"
  port: 1883
  client_id: "mac-studio-monitor"
  username: ""
  password: ""
```

`client_id` must be unique among clients connected to the broker. Change it on
each Mac. If the broker uses TLS, enable `mqtt.tls` and set `ca_certs` when
needed. `insecure: true` disables certificate verification and should only be
used for testing.

Passwords can be kept out of the file with an environment reference:

```yaml
password: "${MQTT_PASSWORD}"
```

The script refuses to start if a referenced variable is unset. When running
under LaunchAgent, add the variable to the plist (see the comment in the sample
plist), because launchd does not inherit your shell environment.

### Publish targets

Each target is one MQTT topic and one payload type:

```yaml
publish:
  qos: 0
  retain: false
  targets:
    - topic: "macos/mac-studio/system"
      payload: "full"

    - topic: "macos/mac-studio/cpu"
      payload: "cpu"

    - topic: "macos/mac-studio/temperature"
      payload: "temperature"
      qos: 1
      retain: true
```

Allowed payloads:

- `full`: the complete snapshot
- `cpu`, `memory`, `network`, `temperature`: only that metric plus the common
  metadata (`schema_version`, `timestamp`, `timestamp_unix`, `hostname`)

Per-target `qos` and `retain` override the section defaults. Use a distinct
topic prefix per Mac if several machines publish to the same broker.

### Update frequency

```yaml
monitor:
  interval_seconds: 10
```

The minimum is 0.5 seconds. Each cycle samples all metrics once and publishes
to every target.

### Network interfaces

By default, all up, non-loopback interfaces are included except common virtual
ones:

```yaml
network:
  interfaces: []          # [] = auto-detect; or e.g. ["en0"]
  exclude_interfaces:
    - "lo0"
    - "awdl0"
    - "llw0"
    - "utun*"
    - "gif0"
    - "stf0"
    - "bridge*"
    - "ap1"
```

Patterns use shell-style glob matching. Excluding `utun*` avoids counting VPN
traffic twice. List interfaces with `ifconfig -l` and inspect them with
`ifconfig en0`.

### CPU temperature, frequency, and power

The `monitor.cpu` section configures the source for all three CPU telemetry
values. `auto` tries, in order:

1. `psutil` (CPU frequency, and temperature where the platform supports it)
2. `macmon` (temperature, current cluster frequency, and CPU power; Apple
   Silicon, no sudo)
3. `osx-cpu-temp` (temperature; Intel)
4. `powermetrics` (temperature, power, and frequency; only when running as
   root, or when `use_sudo: true`)

For Apple Silicon, install macmon:

```sh
brew install macmon
```

macmon is the practical user-space source for CPU temperature, current
frequency, and CPU power on Apple Silicon. macOS does not expose these through
a simple public API, and `psutil.cpu_freq()` commonly reports zero on M-series
Macs. When macmon reports multiple CPU tiers, the published `frequency.mhz` is
the highest current cluster frequency.

For Intel Macs:

```sh
brew install osx-cpu-temp
```

`osx-cpu-temp` supplies temperature only. CPU frequency can come from psutil,
and CPU power can come from `powermetrics` when it is run with root privileges.

If a value is unavailable, the rest of the snapshot is still published and that
metric reports `null`:

```json
{
  "frequency": {
    "mhz": null,
    "status": "unavailable",
    "source": "auto",
    "reason": "no source reported this value"
  }
}
```

You can also supply your own telemetry command. Commands run directly without a
shell, so use a list when arguments contain spaces:

```yaml
cpu:
  method: "command"
  command: ["/usr/local/bin/my-telemetry-tool", "--json"]
```

The command may print JSON containing `cpu_temp_avg`, `cpu_freq_mhz`, and
`cpu_power_watts` / `cpu_power` fields, or text such as `48.5 C`, `3200 MHz`,
and `8.5 W`. `use_sudo: true` runs it as `sudo -n`; passwordless sudo must
already be configured.

Because external helpers can take a moment, readings are cached for
`cache_seconds` (default 5) rather than invoked on every update. The older
`monitor.temperature` section is still accepted as an alias for `monitor.cpu`.

## Published JSON

A full payload looks like this (values are illustrative):

```json
{
  "schema_version": 1,
  "timestamp": "2026-11-23T10:15:30.123+01:00",
  "timestamp_unix": 1795425330.123,
  "hostname": "mac-studio.local",
  "platform": "macOS 15.1",
  "cpu": {
    "percent": 18.4,
    "physical_cores": 10,
    "logical_cores": 10,
    "load_average": [2.1, 1.8, 1.5],
    "frequency": {
      "mhz": 3204.0,
      "status": "ok",
      "source": "macmon"
    },
    "power": {
      "watts": 8.426,
      "status": "ok",
      "source": "macmon"
    }
  },
  "memory": {
    "percent": 61.2,
    "total_bytes": 34359738368,
    "used_bytes": 21021007872,
    "available_bytes": 13338730496
  },
  "network": {
    "bytes_sent_per_sec": 12345,
    "bytes_recv_per_sec": 987654,
    "bytes_sent_total": 123456789,
    "bytes_recv_total": 987654321,
    "interfaces": {
      "en0": {
        "bytes_sent_per_sec": 12345,
        "bytes_recv_per_sec": 987654,
        "bytes_sent_total": 123456789,
        "bytes_recv_total": 987654321
      }
    }
  },
  "temperature": {
    "cpu_celsius": 47.2,
    "status": "ok",
    "source": "macmon"
  }
}
```

Notes:

- `timestamp` is local time with its UTC offset. `timestamp_unix` is the same
  instant as a Unix epoch value.
- CPU percent is measured over the interval between samples. The first sample
  after startup is primed so it is not always `0.0`.
- CPU frequency is in MHz. On hybrid Apple Silicon, `frequency.mhz` is the
  highest current cluster frequency reported by macmon; it is not a single
  fixed clock.
- CPU power is in watts and represents CPU power as reported by the source. It
  is not total system or package power unless the source labels it that way.
- RAM percent follows psutil's `(total - available) / total` calculation.
- Network rates are bytes per second, summed over the selected interfaces.
  Totals are bytes since boot. Per-interface entries are included so a dashboard
  can show the active link. Rates are `null` only if no baseline exists yet
  (for example, the very first sample in a custom integration).
- CPU temperature is in Celsius. `source` identifies the helper that produced
  it.
- `status` is `"ok"` when a value was read and `"unavailable"` otherwise. When
  unavailable, the value is `null` and `reason` explains why.

Topics configured with `payload: "cpu"` receive:

```json
{
  "schema_version": 1,
  "timestamp": "2026-11-23T10:15:30.123+01:00",
  "timestamp_unix": 1795425330.123,
  "hostname": "mac-studio.local",
  "cpu": {
    "percent": 18.4,
    "physical_cores": 10,
    "logical_cores": 10,
    "load_average": [2.1, 1.8, 1.5],
    "frequency": { "mhz": 3204.0, "status": "ok", "source": "macmon" },
    "power": { "watts": 8.426, "status": "ok", "source": "macmon" }
  }
}
```

## Receiving the data

On the destination computer, a quick test with Mosquitto:

```sh
mosquitto_sub -h 192.168.1.50 -p 1883 -t 'macos/mac-studio/#' -v
```

This prints the topic and the JSON payload for every target. From there, feed
the data into Home Assistant, Node-RED, Telegraf, InfluxDB, Grafana, a custom
script, or any other MQTT consumer.

## Run at login with launchd

The included plist is a template. Replace `YOUR_USER`, then install it:

```sh
mkdir -p ~/Library/Logs
cp com.example.macos-mqtt-monitor.plist \
  ~/Library/LaunchAgents/com.example.macos-mqtt-monitor.plist
$EDITOR ~/Library/LaunchAgents/com.example.macos-mqtt-monitor.plist
plutil -lint ~/Library/LaunchAgents/com.example.macos-mqtt-monitor.plist
launchctl bootstrap gui/$(id -u) \
  ~/Library/LaunchAgents/com.example.macos-mqtt-monitor.plist
launchctl kickstart -k gui/$(id -u)/com.example.macos-mqtt-monitor
```

Check status and logs:

```sh
launchctl print gui/$(id -u)/com.example.macos-mqtt-monitor
tail -f ~/Library/Logs/macos-mqtt-monitor.log
```

After editing `config.yaml`, restart the agent:

```sh
launchctl kickstart -k gui/$(id -u)/com.example.macos-mqtt-monitor
```

To remove it:

```sh
launchctl bootout gui/$(id -u)/com.example.macos-mqtt-monitor
rm ~/Library/LaunchAgents/com.example.macos-mqtt-monitor.plist
```

The script looks for `macmon` and `osx-cpu-temp` in `/opt/homebrew/bin`,
`/usr/local/bin`, and `/opt/local/bin` in addition to `PATH`, because launchd
starts agents with a minimal environment.

## Troubleshooting

**`--check-config` reports an error**  
The message names the exact YAML path. Check indentation, quoting, and that
`publish.targets` is a non-empty list.

**No MQTT connection**  
Verify the broker address and port from the Mac:

```sh
nc -vz 192.168.1.50 1883
mosquitto_pub -h 192.168.1.50 -p 1883 -t test -m hello
```

Authentication failures are logged as `MQTT connection refused: ...`. The
daemon keeps retrying with a 1–30 second backoff.

**CPU temperature, frequency, or power is `null`**
Install the helper for your Mac type (`macmon` on Apple Silicon,
`osx-cpu-temp` on Intel), or set `method` and `command` explicitly. On Intel,
CPU power generally requires `powermetrics` with root access. Run
`./system_monitor.py --once --dry-run -v` to see why each source was skipped.

**`sudo -n` fails**  
Passwordless sudo is not configured. Either configure it for the specific
command in `/etc/sudoers.d/`, or use `macmon` (no sudo required).

**Network traffic looks wrong**  
Check `ifconfig -l`, then restrict `network.interfaces` to the physical link
(for example `["en0"]`) or adjust `exclude_interfaces`.

## Security notes

- Plain MQTT (`1883`) is unencrypted. Use MQTT over TLS (`8883`) and broker
  authentication if the network is not fully trusted, or keep the broker on a
  private network/VPN.
- Protect `config.yaml` with `chmod 600` if it contains credentials, or use
  `${ENV_VAR}` references.
- Restrict broker ACLs so the monitor can only publish to its own topic prefix.
- Commands in `monitor.cpu.command` run with your user's privileges. Only use
  commands you trust.
