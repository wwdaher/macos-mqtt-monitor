#!/usr/bin/env python3
"""
macOS system monitor that publishes a JSON snapshot over MQTT.

Metrics: CPU usage, memory usage, network throughput, CPU temperature.
Configuration is read from a YAML file; see config.yaml for the schema.

Requires: psutil, paho-mqtt, PyYAML (see requirements.txt).
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import logging
import math
import os
import platform
import re
import shlex
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import psutil
import yaml
from paho.mqtt import client as mqtt

VERSION = "1.1.0"
SCHEMA_VERSION = 1

DEFAULT_CONFIG_PATH = Path(__file__).with_name("config.yaml")
DEFAULT_EXCLUDED_INTERFACES = [
    "lo0",
    "awdl0",
    "llw0",
    "utun*",
    "gif0",
    "stf0",
    "bridge*",
    "ap1",
]
PAYLOAD_KINDS = ("full", "cpu", "memory", "network", "temperature")
CPU_SENSOR_METHODS = (
    "auto",
    "psutil",
    "osx-cpu-temp",
    "macmon",
    "powermetrics",
    "command",
    "none",
)
BASE_PAYLOAD_KEYS = ("schema_version", "timestamp", "timestamp_unix", "hostname")

log = logging.getLogger("macos-monitor")


class ConfigError(Exception):
    """Raised when the YAML configuration is missing or invalid."""


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _expand_env(value: Any, path: str) -> Any:
    """Recursively expand ${VAR} references in strings."""
    if isinstance(value, dict):
        return {
            key: _expand_env(item, f"{path}.{key}" if path else str(key))
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_expand_env(item, f"{path}[{index}]") for index, item in enumerate(value)]
    if isinstance(value, str):
        def replace(match: re.Match[str]) -> str:
            name = match.group(1)
            if name not in os.environ:
                raise ConfigError(
                    f"{path or 'config'}: environment variable {name!r} is not set"
                )
            return os.environ[name]

        return _ENV_VAR_RE.sub(replace, value)
    return value


def _mapping(value: Any, path: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ConfigError(f"{path} must be a mapping")
    if any(not isinstance(key, str) for key in value):
        raise ConfigError(f"{path} keys must be strings")
    return value


def _required_mapping(value: Any, path: str) -> dict[str, Any]:
    if value is None:
        raise ConfigError(f"{path} section is required")
    return _mapping(value, path)


def _text(
    value: Any,
    path: str,
    *,
    default: str | None = None,
    allow_empty: bool = False,
) -> str:
    if value is None:
        if default is None:
            raise ConfigError(f"{path} is required")
        return default
    if not isinstance(value, str):
        raise ConfigError(f"{path} must be a string")
    if not allow_empty and not value.strip():
        raise ConfigError(f"{path} must not be empty")
    return value


def _boolean(value: Any, path: str, *, default: bool) -> bool:
    if value is None:
        return default
    if not isinstance(value, bool):
        raise ConfigError(f"{path} must be true or false")
    return value


def _number(
    value: Any,
    path: str,
    *,
    default: float,
    minimum: float,
    maximum: float,
) -> float:
    if value is None:
        value = default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{path} must be a number")
    number = float(value)
    if not math.isfinite(number):
        raise ConfigError(f"{path} must be a finite number")
    if not minimum <= number <= maximum:
        raise ConfigError(f"{path} must be between {minimum} and {maximum}")
    return number


def _integer(
    value: Any,
    path: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    if value is None:
        value = default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{path} must be an integer")
    if not minimum <= value <= maximum:
        raise ConfigError(f"{path} must be between {minimum} and {maximum}")
    return value


def _string_list(value: Any, path: str, *, default: list[str]) -> list[str]:
    if value is None:
        return list(default)
    if not isinstance(value, list):
        raise ConfigError(f"{path} must be a list of strings")
    result: list[str] = []
    for index, item in enumerate(value):
        if not isinstance(item, str) or not item.strip():
            raise ConfigError(f"{path}[{index}] must be a non-empty string")
        result.append(item)
    return result


def _sensor_command(value: Any, path: str) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        command = shlex.split(value)
    elif isinstance(value, list):
        if any(not isinstance(item, str) for item in value):
            raise ConfigError(f"{path} must contain strings only")
        command = list(value)
    else:
        raise ConfigError(f"{path} must be a string or a list of strings")
    return command


def load_config(path: Path) -> dict[str, Any]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read config file {path}: {exc}") from exc

    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}") from exc

    if not isinstance(raw, dict):
        raise ConfigError(f"{path}: the document root must be a mapping")

    raw = _expand_env(raw, "")

    mqtt_raw = _required_mapping(raw.get("mqtt"), "mqtt")
    host = _text(mqtt_raw.get("host"), "mqtt.host").strip()
    port = _integer(mqtt_raw.get("port"), "mqtt.port", default=1883, minimum=1, maximum=65535)
    client_id = _text(
        mqtt_raw.get("client_id"),
        "mqtt.client_id",
        default=f"macos-monitor-{socket.gethostname()}",
    ).strip()
    keepalive = _integer(
        mqtt_raw.get("keepalive"), "mqtt.keepalive", default=60, minimum=5, maximum=3600
    )
    username = _text(
        mqtt_raw.get("username"), "mqtt.username", default="", allow_empty=True
    )
    password = _text(
        mqtt_raw.get("password"), "mqtt.password", default="", allow_empty=True
    )
    if password and not username:
        raise ConfigError("mqtt.password requires mqtt.username")

    tls_raw = _mapping(mqtt_raw.get("tls"), "mqtt.tls")
    tls = {
        "enabled": _boolean(tls_raw.get("enabled"), "mqtt.tls.enabled", default=False),
        "ca_certs": _text(
            tls_raw.get("ca_certs"),
            "mqtt.tls.ca_certs",
            default="",
            allow_empty=True,
        ),
        "certfile": _text(
            tls_raw.get("certfile"),
            "mqtt.tls.certfile",
            default="",
            allow_empty=True,
        ),
        "keyfile": _text(
            tls_raw.get("keyfile"),
            "mqtt.tls.keyfile",
            default="",
            allow_empty=True,
        ),
        "insecure": _boolean(
            tls_raw.get("insecure"), "mqtt.tls.insecure", default=False
        ),
    }

    publish_raw = _required_mapping(raw.get("publish"), "publish")
    default_qos = _integer(publish_raw.get("qos"), "publish.qos", default=0, minimum=0, maximum=2)
    default_retain = _boolean(
        publish_raw.get("retain"), "publish.retain", default=False
    )

    targets_raw = publish_raw.get("targets")
    if not isinstance(targets_raw, list) or not targets_raw:
        raise ConfigError("publish.targets must be a non-empty list")

    targets: list[dict[str, Any]] = []
    seen_topics: set[str] = set()
    for index, item in enumerate(targets_raw):
        item_path = f"publish.targets[{index}]"
        target_raw = _required_mapping(item, item_path)
        topic = _text(target_raw.get("topic"), f"{item_path}.topic").strip()
        if any(char in topic for char in "+#"):
            raise ConfigError(f"{item_path}.topic must not contain MQTT wildcards (+ or #)")
        if topic in seen_topics:
            raise ConfigError(f"{item_path}.topic duplicates {topic!r}")
        seen_topics.add(topic)

        payload = _text(
            target_raw.get("payload"), f"{item_path}.payload", default="full"
        ).lower()
        if payload not in PAYLOAD_KINDS:
            raise ConfigError(
                f"{item_path}.payload must be one of: {', '.join(PAYLOAD_KINDS)}"
            )
        qos = _integer(
            target_raw.get("qos"), f"{item_path}.qos", default=default_qos, minimum=0, maximum=2
        )
        retain = _boolean(
            target_raw.get("retain"), f"{item_path}.retain", default=default_retain
        )
        targets.append({"topic": topic, "payload": payload, "qos": qos, "retain": retain})

    monitor_raw = _mapping(raw.get("monitor"), "monitor")
    interval = _number(
        monitor_raw.get("interval_seconds"),
        "monitor.interval_seconds",
        default=10.0,
        minimum=0.5,
        maximum=86400.0,
    )

    network_raw = _mapping(monitor_raw.get("network"), "monitor.network")
    network = {
        "interfaces": _string_list(
            network_raw.get("interfaces"),
            "monitor.network.interfaces",
            default=[],
        ),
        "exclude_interfaces": _string_list(
            network_raw.get("exclude_interfaces"),
            "monitor.network.exclude_interfaces",
            default=DEFAULT_EXCLUDED_INTERFACES,
        ),
    }

    sensor_raw = monitor_raw.get("cpu")
    sensor_path = "monitor.cpu"
    if sensor_raw is None:
        # Backward compatibility with the 1.0 configuration layout.
        sensor_raw = monitor_raw.get("temperature")
        sensor_path = "monitor.temperature"
    elif "temperature" in monitor_raw:
        raise ConfigError(
            "monitor.cpu replaces monitor.temperature; use only monitor.cpu"
        )

    sensor_raw = _mapping(sensor_raw, sensor_path)
    method = _text(
        sensor_raw.get("method"),
        f"{sensor_path}.method",
        default="auto",
    ).strip().lower().replace("_", "-")
    if method not in CPU_SENSOR_METHODS:
        raise ConfigError(
            f"{sensor_path}.method must be one of: "
            + ", ".join(CPU_SENSOR_METHODS)
        )
    command = _sensor_command(
        sensor_raw.get("command"), f"{sensor_path}.command"
    )
    if method == "command" and not command:
        raise ConfigError(
            f"{sensor_path}.command is required when method is 'command'"
        )
    sensors = {
        "method": method,
        "command": command,
        "use_sudo": _boolean(
            sensor_raw.get("use_sudo"),
            f"{sensor_path}.use_sudo",
            default=False,
        ),
        "timeout_seconds": _number(
            sensor_raw.get("timeout_seconds"),
            f"{sensor_path}.timeout_seconds",
            default=5.0,
            minimum=0.5,
            maximum=30.0,
        ),
        "cache_seconds": _number(
            sensor_raw.get("cache_seconds"),
            f"{sensor_path}.cache_seconds",
            default=5.0,
            minimum=0.0,
            maximum=3600.0,
        ),
    }

    return {
        "mqtt": {
            "host": host,
            "port": port,
            "client_id": client_id,
            "keepalive": keepalive,
            "username": username,
            "password": password,
            "tls": tls,
        },
        "publish": {
            "qos": default_qos,
            "retain": default_retain,
            "targets": targets,
        },
        "monitor": {
            "interval_seconds": interval,
            "network": network,
            "sensors": sensors,
        },
    }


def config_summary(config: dict[str, Any]) -> str:
    broker = config["mqtt"]
    targets = config["publish"]["targets"]
    sensors = config["monitor"]["sensors"]
    lines = [
        "Configuration OK",
        f"  Broker:    {broker['host']}:{broker['port']}"
        + (" (TLS)" if broker["tls"]["enabled"] else ""),
        f"  Interval:  {config['monitor']['interval_seconds']:g} seconds",
        f"  Targets:   {len(targets)}",
    ]
    for target in targets:
        lines.append(
            f"    - {target['topic']}  payload={target['payload']} "
            f"qos={target['qos']} retain={str(target['retain']).lower()}"
        )
    lines.append(f"  CPU source: {sensors['method']}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Temperature
# ---------------------------------------------------------------------------


class SensorUnavailable(Exception):
    """Raised when a CPU sensor source cannot provide any requested value."""


def _is_root() -> bool:
    geteuid = getattr(os, "geteuid", None)
    return bool(geteuid and geteuid() == 0)


def _which(binary: str) -> str | None:
    """Find a binary, including common Homebrew/MacPorts locations.

    launchd starts agents with a minimal PATH, so relying on shutil.which()
    alone would miss tools installed in /opt/homebrew/bin or /usr/local/bin.
    """
    found = shutil.which(binary)
    if found:
        return found
    for directory in ("/opt/homebrew/bin", "/usr/local/bin", "/opt/local/bin"):
        candidate = Path(directory) / binary
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    return None


def _valid_temperature(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number) or not -20.0 <= number <= 150.0:
        return None
    return round(number, 1)


def _valid_frequency_mhz(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number) or not 1.0 <= number <= 10000.0:
        return None
    return round(number, 1)


def _valid_power_watts(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number) or not 0.0 <= number <= 1000.0:
        return None
    return round(number, 3)


def _json_candidates(text: str) -> list[Any]:
    """Decode a JSON document, JSON lines, or multi-line JSON objects."""
    stripped = text.strip()
    if not stripped:
        return []

    candidates: list[Any] = []
    try:
        candidates.append(json.loads(stripped))
    except json.JSONDecodeError:
        start = stripped.find("{")
        end = stripped.rfind("}")
        if start != -1 and end > start:
            try:
                candidates.append(json.loads(stripped[start : end + 1]))
            except json.JSONDecodeError:
                pass
        for line in stripped.splitlines():
            line = line.strip()
            if not line.startswith(("{", "[")):
                continue
            try:
                candidates.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return candidates


def _json_number_for_keys(value: Any, keys: set[str]) -> float | None:
    """Find the first numeric value whose normalized key is in keys."""
    if isinstance(value, dict):
        for key, item in value.items():
            normalized = str(key).lower().replace("-", "_")
            if normalized in keys and not isinstance(item, bool):
                if isinstance(item, (int, float)):
                    return float(item)
        for item in value.values():
            number = _json_number_for_keys(item, keys)
            if number is not None:
                return number
    elif isinstance(value, list):
        for item in value:
            number = _json_number_for_keys(item, keys)
            if number is not None:
                return number
    return None


def _temp_from_json_object(value: Any) -> float | None:
    """Search a decoded JSON object for a CPU temperature field."""
    if isinstance(value, dict):
        for key, item in value.items():
            normalized = str(key).lower().replace("-", "_")
            if normalized in {
                "cpu_temp_avg",
                "cpu_temp",
                "cpu_temperature",
                "cpu_temp_celsius",
                "cputemp",
            }:
                temperature = _valid_temperature(item)
                if temperature is not None:
                    return temperature
        for item in value.values():
            temperature = _temp_from_json_object(item)
            if temperature is not None:
                return temperature
    elif isinstance(value, list):
        for item in value:
            temperature = _temp_from_json_object(item)
            if temperature is not None:
                return temperature
    return None


def _temp_from_text(text: str) -> float | None:
    """Parse a temperature from JSON lines or a line containing e.g. 48.5 C."""
    stripped = text.strip()
    if not stripped:
        return None

    for candidate in _json_candidates(stripped):
        temperature = _temp_from_json_object(candidate)
        if temperature is not None:
            return temperature

    match = re.search(
        r"(-?\d+(?:\.\d+)?)\s*(?:°\s*)?C(?:\b|$)", stripped, re.IGNORECASE
    )
    if match:
        return _valid_temperature(float(match.group(1)))
    return None


_POWERMETRICS_CPU_TEMP_RE = re.compile(
    r"CPU[^\n:]*?(?:die\s+)?temperature[^\n:]*:\s*(-?\d+(?:\.\d+)?)",
    re.IGNORECASE,
)
_POWERMETRICS_CPU_POWER_RE = re.compile(
    r"^\s*CPU\s+Power:\s*([\d.]+)\s*(mW|W)\b", re.IGNORECASE | re.MULTILINE
)
_POWERMETRICS_PACKAGE_POWER_RE = re.compile(
    r"^\s*(?:CPU\s+)?Package\s+Power:\s*([\d.]+)\s*(mW|W)\b",
    re.IGNORECASE | re.MULTILINE,
)
_POWERMETRICS_AVG_FREQ_RE = re.compile(
    r"CPU Average frequency as fraction of nominal:.*?\(([\d.]+)\s*MHz\)",
    re.IGNORECASE,
)
_POWERMETRICS_CLUSTER_FREQ_RE = re.compile(
    r"^\s*(?:CPU|P-Core|E-Core|P-Cluster|E-Cluster)"
    r"[^\n:]*?frequency[^\n:]*:\s*([\d.]+)\s*MHz",
    re.IGNORECASE | re.MULTILINE,
)
_CPU_FREQ_JSON_KEYS = {
    "cpu_freq_mhz",
    "cpu_frequency_mhz",
    "frequency_mhz",
    "freq_mhz",
}
_CPU_POWER_JSON_KEYS = {"cpu_power_watts", "cpu_power", "power_watts"}


class CpuSensorReader:
    """Reads CPU temperature, frequency, and power, with caching."""

    def __init__(self, config: dict[str, Any]):
        self.method: str = config["method"]
        self.command: list[str] = config["command"]
        self.use_sudo: bool = config["use_sudo"]
        self.timeout: float = config["timeout_seconds"]
        self.cache_seconds: float = config["cache_seconds"]
        self._cached: dict[str, dict[str, Any]] | None = None
        self._cached_at = 0.0

    def read(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        if (
            self.cache_seconds > 0
            and self._cached is not None
            and now - self._cached_at < self.cache_seconds
        ):
            return {name: dict(value) for name, value in self._cached.items()}

        problems: list[str] = []
        try:
            readings, problems = self._read_uncached()
        except SensorUnavailable as exc:
            log.debug("CPU sensors unavailable: %s", exc)
            readings = {}
            problems = [str(exc)]
        except Exception as exc:  # defensive: monitoring must never stop
            log.debug("Unexpected CPU sensor error: %s", exc, exc_info=True)
            readings = {}
            problems = [f"unexpected error: {exc}"]

        reason = "; ".join(problems) or "no source reported this value"
        result: dict[str, dict[str, Any]] = {}
        for field, json_key in (
            ("temperature", "cpu_celsius"),
            ("frequency", "mhz"),
            ("power", "watts"),
        ):
            if field in readings:
                value, source = readings[field]
                result[field] = {
                    json_key: value,
                    "status": "ok",
                    "source": source,
                }
            else:
                result[field] = {
                    json_key: None,
                    "status": "unavailable",
                    "source": self.method,
                    "reason": reason[:400],
                }
                log.debug("CPU %s unavailable: %s", field, reason)

        self._cached = result
        self._cached_at = now
        return {name: dict(value) for name, value in result.items()}

    def _read_uncached(
        self,
    ) -> tuple[dict[str, tuple[float, str]], list[str]]:
        if self.method == "none":
            return {}, ["CPU sensor monitoring is disabled"]

        if self.method == "auto":
            providers: list[tuple[str, Callable[[], dict[str, tuple[float, str]]]]] = [
                ("psutil", self._psutil_readings),
                ("macmon", self._macmon_readings),
                ("osx-cpu-temp", self._osx_cpu_temp_reading),
            ]
            if _is_root() or self.use_sudo:
                providers.append(("powermetrics", self._powermetrics_readings))
        else:
            provider_map: dict[
                str, Callable[[], dict[str, tuple[float, str]]]
            ] = {
                "psutil": self._psutil_readings,
                "osx-cpu-temp": self._osx_cpu_temp_reading,
                "macmon": self._macmon_readings,
                "powermetrics": self._powermetrics_readings,
                "command": self._command_readings,
            }
            providers = [(self.method, provider_map[self.method])]

        readings: dict[str, tuple[float, str]] = {}
        problems: list[str] = []
        for name, provider in providers:
            try:
                partial = provider()
            except SensorUnavailable as exc:
                problems.append(f"{name}: {exc}")
                continue
            except Exception as exc:
                problems.append(f"{name}: {exc}")
                continue

            for field, value in partial.items():
                readings.setdefault(field, value)
            if len(readings) == 3:
                break

        return readings, problems

    def _psutil_readings(self) -> dict[str, tuple[float, str]]:
        readings: dict[str, tuple[float, str]] = {}
        problems: list[str] = []

        try:
            frequency = psutil.cpu_freq()
            if frequency is None:
                problems.append("cpu_freq returned no data")
            else:
                mhz = _valid_frequency_mhz(getattr(frequency, "current", None))
                if mhz is not None:
                    readings["frequency"] = (mhz, "psutil")
                else:
                    problems.append("cpu_freq returned no current frequency")
        except (AttributeError, NotImplementedError) as exc:
            problems.append(f"cpu_freq unsupported: {exc}")
        except Exception as exc:
            problems.append(f"cpu_freq failed: {exc}")

        try:
            temperature, source = self._psutil_temperature()
            readings["temperature"] = (temperature, source)
        except SensorUnavailable as exc:
            problems.append(f"temperature: {exc}")
        except Exception as exc:
            problems.append(f"temperature: {exc}")

        if not readings:
            raise SensorUnavailable("; ".join(problems) or "no CPU sensors")
        return readings

    def _osx_cpu_temp_reading(self) -> dict[str, tuple[float, str]]:
        temperature, source = self._osx_cpu_temp()
        return {"temperature": (temperature, source)}

    def _psutil_temperature(self) -> tuple[float, str]:
        sensors = getattr(psutil, "sensors_temperatures", None)
        if not callable(sensors):
            raise SensorUnavailable("psutil has no temperature API on this platform")
        try:
            groups = sensors(fahrenheit=False)
        except Exception as exc:
            raise SensorUnavailable(f"psutil sensor read failed: {exc}") from exc
        if not groups:
            raise SensorUnavailable("psutil found no temperature sensors")

        preferred = ("coretemp", "cpu_thermal", "k10temp", "acpitz", "cpu")
        ordered: list[tuple[str, Any]] = []
        for name in preferred:
            if name in groups:
                ordered.append((name, groups[name]))
        ordered.extend((name, entries) for name, entries in groups.items() if name not in preferred)

        for name, entries in ordered:
            values = [
                _valid_temperature(entry.current)
                for entry in entries
                if getattr(entry, "current", None) is not None
            ]
            values = [value for value in values if value is not None]
            if values:
                return max(values), f"psutil:{name}"

        raise SensorUnavailable("psutil temperature sensors returned no values")

    def _run(self, args: list[str], *, allow_sudo: bool = True) -> str:
        command = list(args)
        if allow_sudo and self.use_sudo and not _is_root():
            command = ["sudo", "-n", *command]
        try:
            process = subprocess.run(
                command,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                stdin=subprocess.DEVNULL,
                timeout=self.timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            raise SensorUnavailable(f"{command[0]!r} not found") from exc
        except subprocess.TimeoutExpired as exc:
            raise SensorUnavailable(
                f"{command[0]} timed out after {self.timeout:g}s"
            ) from exc
        except OSError as exc:
            raise SensorUnavailable(f"could not run {command[0]!r}: {exc}") from exc

        if process.returncode != 0:
            detail = (process.stderr or process.stdout or "").strip().replace("\n", " ")
            detail = detail[:200] or "no error output"
            raise SensorUnavailable(
                f"{command[0]} exited with status {process.returncode}: {detail}"
            )
        return process.stdout

    def _osx_cpu_temp(self) -> tuple[float, str]:
        binary = _which("osx-cpu-temp")
        if not binary:
            raise SensorUnavailable("not installed")
        output = self._run([binary, "-C"], allow_sudo=False)
        temperature = _temp_from_text(output)
        if temperature is None:
            raise SensorUnavailable(f"could not parse output: {output.strip()[:120]!r}")
        return temperature, "osx-cpu-temp"

    def _macmon_readings(self) -> dict[str, tuple[float, str]]:
        binary = _which("macmon")
        if not binary:
            raise SensorUnavailable("not installed (brew install macmon)")
        # macmon pipe emits one JSON object per sample. A single short sample
        # provides temperature, current cluster frequencies, and CPU power.
        # Do not run macmon with sudo: it is designed to run as the user.
        output = self._run(
            [binary, "pipe", "-s", "1", "-i", "500"], allow_sudo=False
        )
        data: dict[str, Any] | None = None
        for candidate in _json_candidates(output):
            if isinstance(candidate, dict):
                data = candidate
                break
            if isinstance(candidate, list):
                for item in candidate:
                    if isinstance(item, dict):
                        data = item
                        break
            if data is not None:
                break
        if data is None:
            raise SensorUnavailable(
                f"macmon returned no JSON: {output.strip()[:120]!r}"
            )

        readings: dict[str, tuple[float, str]] = {}
        temperature = _temp_from_json_object(data)
        if temperature is not None:
            readings["temperature"] = (temperature, "macmon")

        power = _valid_power_watts(
            _json_number_for_keys(data, {"cpu_power", "cpu_power_watts"})
        )
        if power is not None:
            readings["power"] = (power, "macmon")

        frequencies: list[float] = []
        tiers = data.get("cpu_tiers")
        if isinstance(tiers, list):
            for tier in tiers:
                if not isinstance(tier, dict):
                    continue
                value = _valid_frequency_mhz(tier.get("freq_mhz"))
                if value is not None:
                    frequencies.append(value)
        if not frequencies:
            for key in ("pcpu_freq_mhz", "ecpu_freq_mhz", "cpu_freq_mhz"):
                value = _valid_frequency_mhz(data.get(key))
                if value is not None:
                    frequencies.append(value)
        if frequencies:
            # On hybrid Apple Silicon there is no single clock. Report the
            # highest current cluster frequency.
            readings["frequency"] = (max(frequencies), "macmon")

        if not readings:
            raise SensorUnavailable(
                f"macmon returned no CPU telemetry: {output.strip()[:120]!r}"
            )
        return readings

    def _powermetrics_readings(self) -> dict[str, tuple[float, str]]:
        binary = _which("powermetrics") or "/usr/bin/powermetrics"
        if not _is_root() and not self.use_sudo:
            raise SensorUnavailable(
                "requires root; set monitor.cpu.use_sudo: true for passwordless sudo"
            )

        readings: dict[str, tuple[float, str]] = {}
        problems: list[str] = []

        try:
            output = self._run(
                [binary, "--samplers", "smc", "-n", "1", "-i", "200"],
                allow_sudo=True,
            )
            for raw in _POWERMETRICS_CPU_TEMP_RE.findall(output):
                temperature = _valid_temperature(float(raw))
                if temperature is not None:
                    readings["temperature"] = (temperature, "powermetrics")
                    break
            if "temperature" not in readings:
                problems.append("no CPU temperature in smc output")
        except SensorUnavailable as exc:
            problems.append(f"smc: {exc}")

        try:
            output = self._run(
                [binary, "--samplers", "cpu_power", "-n", "1", "-i", "200"],
                allow_sudo=True,
            )
            power = self._power_from_powermetrics(output)
            if power is not None:
                readings["power"] = (power, "powermetrics")
            else:
                problems.append("no CPU power in cpu_power output")

            frequency = self._frequency_from_powermetrics(output)
            if frequency is not None:
                readings["frequency"] = (frequency, "powermetrics")
            else:
                problems.append("no CPU frequency in cpu_power output")
        except SensorUnavailable as exc:
            problems.append(f"cpu_power: {exc}")

        if not readings:
            raise SensorUnavailable("; ".join(problems) or "powermetrics gave no data")
        return readings

    @staticmethod
    def _power_from_powermetrics(text: str) -> float | None:
        for pattern in (
            _POWERMETRICS_CPU_POWER_RE,
            _POWERMETRICS_PACKAGE_POWER_RE,
        ):
            match = pattern.search(text)
            if not match:
                continue
            value = float(match.group(1))
            if match.group(2).lower() == "mw":
                value /= 1000.0
            power = _valid_power_watts(value)
            if power is not None:
                return power
        return None

    @staticmethod
    def _frequency_from_powermetrics(text: str) -> float | None:
        match = _POWERMETRICS_AVG_FREQ_RE.search(text)
        if match:
            frequency = _valid_frequency_mhz(float(match.group(1)))
            if frequency is not None:
                return frequency

        values: list[float] = []
        for raw in _POWERMETRICS_CLUSTER_FREQ_RE.findall(text):
            frequency = _valid_frequency_mhz(float(raw))
            if frequency is not None:
                values.append(frequency)
        if values:
            return max(values)
        return None

    def _command_readings(self) -> dict[str, tuple[float, str]]:
        if not self.command:
            raise SensorUnavailable("no command configured")
        output = self._run(self.command, allow_sudo=True)

        readings: dict[str, tuple[float, str]] = {}
        temperature = _temp_from_text(output)
        if temperature is not None:
            readings["temperature"] = (temperature, "command")

        frequency: float | None = None
        power: float | None = None
        for candidate in _json_candidates(output):
            if frequency is None:
                frequency = _valid_frequency_mhz(
                    _json_number_for_keys(candidate, _CPU_FREQ_JSON_KEYS)
                )
            if power is None:
                power = _valid_power_watts(
                    _json_number_for_keys(candidate, _CPU_POWER_JSON_KEYS)
                )

        if frequency is None:
            match = re.search(
                r"(-?\d+(?:\.\d+)?)\s*MHz\b", output, re.IGNORECASE
            )
            if match:
                frequency = _valid_frequency_mhz(float(match.group(1)))
        if power is None:
            match = re.search(
                r"(-?\d+(?:\.\d+)?)\s*(mW|W)\b", output, re.IGNORECASE
            )
            if match:
                value = float(match.group(1))
                if match.group(2).lower() == "mw":
                    value /= 1000.0
                power = _valid_power_watts(value)

        if frequency is not None:
            readings["frequency"] = (frequency, "command")
        if power is not None:
            readings["power"] = (power, "command")

        if not readings:
            raise SensorUnavailable(
                "could not parse CPU telemetry from command output: "
                f"{output.strip()[:120]!r}"
            )
        return readings


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------


def _matches_any(name: str, patterns: list[str]) -> bool:
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in patterns)


class NetworkSampler:
    """Computes per-interface and aggregate throughput from counter deltas."""

    def __init__(self, interfaces: list[str], exclude: list[str]):
        self.interfaces = interfaces
        self.exclude = exclude
        self._last: dict[str, Any] | None = None
        self._last_at: float | None = None

    def _selected_counters(self) -> dict[str, Any]:
        counters = psutil.net_io_counters(pernic=True)
        try:
            stats = psutil.net_if_stats()
        except Exception:
            stats = {}

        selected: dict[str, Any] = {}
        for name, counter in counters.items():
            if self.interfaces and not _matches_any(name, self.interfaces):
                continue
            if self.exclude and _matches_any(name, self.exclude):
                continue
            interface_stats = stats.get(name)
            if interface_stats is not None and not interface_stats.isup:
                continue
            selected[name] = counter
        return selected

    def prime(self) -> None:
        """Take a baseline so the first published sample has real rates."""
        self._last = self._selected_counters()
        self._last_at = time.monotonic()

    def sample(self) -> dict[str, Any]:
        current = self._selected_counters()
        now = time.monotonic()
        elapsed = None if self._last_at is None else now - self._last_at

        interfaces: dict[str, Any] = {}
        total_sent = 0
        total_recv = 0
        total_sent_rate = 0
        total_recv_rate = 0
        rates_available = self._last is not None and elapsed is not None and elapsed > 0

        for name in sorted(current):
            counter = current[name]
            sent_total = int(counter.bytes_sent)
            recv_total = int(counter.bytes_recv)
            total_sent += sent_total
            total_recv += recv_total

            sent_rate: int | None = None
            recv_rate: int | None = None
            previous = self._last.get(name) if self._last is not None else None
            if previous is not None and rates_available:
                sent_rate = int(
                    round(max(0, sent_total - int(previous.bytes_sent)) / elapsed)
                )
                recv_rate = int(
                    round(max(0, recv_total - int(previous.bytes_recv)) / elapsed)
                )
                total_sent_rate += sent_rate
                total_recv_rate += recv_rate

            interfaces[name] = {
                "bytes_sent_per_sec": sent_rate,
                "bytes_recv_per_sec": recv_rate,
                "bytes_sent_total": sent_total,
                "bytes_recv_total": recv_total,
            }

        self._last = current
        self._last_at = now

        return {
            "bytes_sent_per_sec": total_sent_rate if rates_available else None,
            "bytes_recv_per_sec": total_recv_rate if rates_available else None,
            "bytes_sent_total": total_sent,
            "bytes_recv_total": total_recv,
            "interfaces": interfaces,
        }


# ---------------------------------------------------------------------------
# Snapshot collection
# ---------------------------------------------------------------------------


class Collector:
    def __init__(self, config: dict[str, Any]):
        monitor = config["monitor"]
        self.network = NetworkSampler(
            monitor["network"]["interfaces"],
            monitor["network"]["exclude_interfaces"],
        )
        self.sensors = CpuSensorReader(monitor["sensors"])
        self.hostname = socket.gethostname()
        self.os_name = self._os_name()

    @staticmethod
    def _os_name() -> str:
        if sys.platform == "darwin":
            version = platform.mac_ver()[0]
            return f"macOS {version}".strip()
        return platform.platform(terse=True)

    def prime(self) -> None:
        # The first psutil.cpu_percent() call always returns 0.0. Prime it and
        # the network counters, then let the configured interval elapse.
        psutil.cpu_percent(interval=None)
        self.network.prime()

    def collect(self) -> dict[str, Any]:
        cpu_percent = psutil.cpu_percent(interval=None)
        memory = psutil.virtual_memory()

        try:
            load_average: list[float] | None = [
                round(value, 2) for value in os.getloadavg()
            ]
        except (AttributeError, OSError):
            load_average = None

        physical_cores = psutil.cpu_count(logical=False)
        logical_cores = psutil.cpu_count(logical=True)

        network = self.network.sample()
        sensor_data = self.sensors.read()
        now = datetime.now().astimezone()

        return {
            "schema_version": SCHEMA_VERSION,
            "timestamp": now.isoformat(timespec="milliseconds"),
            "timestamp_unix": round(now.timestamp(), 3),
            "hostname": self.hostname,
            "platform": self.os_name,
            "cpu": {
                "percent": round(float(cpu_percent), 1),
                "physical_cores": physical_cores,
                "logical_cores": logical_cores,
                "load_average": load_average,
                "frequency": sensor_data["frequency"],
                "power": sensor_data["power"],
            },
            "memory": {
                "percent": round(float(memory.percent), 1),
                "total_bytes": int(memory.total),
                "used_bytes": int(memory.used),
                "available_bytes": int(memory.available),
            },
            "network": network,
            "temperature": sensor_data["temperature"],
        }


def payload_for(snapshot: dict[str, Any], kind: str) -> dict[str, Any]:
    if kind == "full":
        return snapshot
    payload = {key: snapshot[key] for key in BASE_PAYLOAD_KEYS}
    payload[kind] = snapshot[kind]
    return payload


# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------


class Publisher:
    def __init__(self, config: dict[str, Any]):
        self.mqtt_config = config["mqtt"]
        self.targets = config["publish"]["targets"]
        self.connected = threading.Event()
        self._closing = False
        self._client: mqtt.Client | None = None

    def start(self) -> None:
        mqtt_config = self.mqtt_config
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=mqtt_config["client_id"],
            protocol=mqtt.MQTTv311,
        )
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.reconnect_delay_set(min_delay=1, max_delay=30)

        if mqtt_config["username"]:
            client.username_pw_set(
                mqtt_config["username"], mqtt_config["password"] or None
            )

        tls = mqtt_config["tls"]
        if tls["enabled"]:
            client.tls_set(
                ca_certs=tls["ca_certs"] or None,
                certfile=tls["certfile"] or None,
                keyfile=tls["keyfile"] or None,
                cert_reqs=ssl.CERT_REQUIRED,
            )
            if tls["insecure"]:
                client.tls_insecure_set(True)

        self._client = client
        client.connect_async(
            mqtt_config["host"],
            port=mqtt_config["port"],
            keepalive=mqtt_config["keepalive"],
        )
        client.loop_start()

    def wait_until_connected(self, timeout: float) -> bool:
        return self.connected.wait(timeout)

    def is_connected(self) -> bool:
        return bool(self._client and self._client.is_connected())

    def publish_snapshot(self, snapshot: dict[str, Any]) -> int:
        client = self._client
        if client is None or not client.is_connected():
            log.debug("MQTT is not connected; skipping this publish cycle")
            return 0

        published = 0
        for target in self.targets:
            payload = payload_for(snapshot, target["payload"])
            encoded = json.dumps(
                payload,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            info = client.publish(
                target["topic"],
                payload=encoded,
                qos=target["qos"],
                retain=target["retain"],
            )
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                log.warning(
                    "Publish to %s failed: %s",
                    target["topic"],
                    mqtt.error_string(info.rc),
                )
                continue

            if target["qos"] > 0:
                if not client.is_connected():
                    log.warning(
                        "Publish to %s was interrupted by a disconnect",
                        target["topic"],
                    )
                    continue
                try:
                    info.wait_for_publish(timeout=5)
                except (RuntimeError, ValueError) as exc:
                    log.warning(
                        "Publish to %s was not acknowledged: %s",
                        target["topic"],
                        exc,
                    )
                    continue
                if not info.is_published():
                    log.warning(
                        "Publish to %s was not acknowledged within 5 seconds",
                        target["topic"],
                    )
                    continue
            else:
                # QoS 0 has no acknowledgement, but waiting until the message
                # has left the outgoing queue avoids losing it during an
                # immediate disconnect in --once mode.
                try:
                    info.wait_for_publish(timeout=5)
                except (RuntimeError, ValueError) as exc:
                    log.warning(
                        "Publish to %s failed: %s", target["topic"], exc
                    )
                    continue
                if not info.is_published():
                    log.warning(
                        "Publish to %s was not sent within 5 seconds",
                        target["topic"],
                    )
                    continue

            published += 1
            log.debug(
                "Published %s payload to %s (%d bytes)",
                target["payload"],
                target["topic"],
                len(encoded),
            )
        return published

    def stop(self) -> None:
        self._closing = True
        client = self._client
        if client is None:
            return
        try:
            client.disconnect()
        except Exception:
            log.debug("Error while disconnecting MQTT client", exc_info=True)
        finally:
            try:
                client.loop_stop()
            except Exception:
                log.debug("Error while stopping MQTT loop", exc_info=True)
        self.connected.clear()

    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None,
    ) -> None:
        if getattr(reason_code, "is_failure", False):
            log.error("MQTT connection refused: %s", reason_code)
            self.connected.clear()
            return
        log.info(
            "Connected to MQTT broker %s:%s",
            self.mqtt_config["host"],
            self.mqtt_config["port"],
        )
        self.connected.set()

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None,
    ) -> None:
        self.connected.clear()
        if self._closing:
            log.debug("Disconnected from MQTT broker")
            return
        if getattr(reason_code, "is_failure", False):
            log.warning("MQTT connection lost: %s", reason_code)
        else:
            log.warning("MQTT connection closed; reconnecting")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


def _install_signal_handlers(stop: threading.Event) -> None:
    def handle_signal(signum: int, frame: Any) -> None:
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, handle_signal)
        except (ValueError, OSError):
            pass


def _log_startup(config: dict[str, Any], dry_run: bool) -> None:
    broker = config["mqtt"]
    targets = config["publish"]["targets"]
    log.info(
        "Starting monitor: broker=%s:%s interval=%gs targets=%d%s",
        broker["host"],
        broker["port"],
        config["monitor"]["interval_seconds"],
        len(targets),
        " (dry run)" if dry_run else "",
    )
    for target in targets:
        log.info(
            "  target %s payload=%s qos=%d retain=%s",
            target["topic"],
            target["payload"],
            target["qos"],
            target["retain"],
        )


def run_monitor(config: dict[str, Any], *, once: bool, dry_run: bool) -> int:
    collector = Collector(config)
    interval = float(config["monitor"]["interval_seconds"])
    target_count = len(config["publish"]["targets"])
    stop = threading.Event()
    _install_signal_handlers(stop)
    _log_startup(config, dry_run)

    if dry_run:
        collector.prime()
        delay = 1.0 if once else interval
        while not stop.is_set():
            if stop.wait(delay):
                break
            try:
                snapshot = collector.collect()
            except Exception:
                log.exception("Failed to collect system metrics")
                return 1
            print(
                json.dumps(
                    snapshot, indent=2, ensure_ascii=False, allow_nan=False
                ),
                flush=True,
            )
            if once:
                break
        return 0

    publisher = Publisher(config)
    try:
        publisher.start()
    except Exception as exc:
        log.error("Could not initialize the MQTT client: %s", exc)
        return 1

    if not publisher.wait_until_connected(10.0):
        log.warning(
            "Could not connect to the MQTT broker within 10 seconds; "
            "will keep retrying in the background"
        )
        if once:
            publisher.stop()
            return 1

    collector.prime()
    delay = 1.0 if once else interval
    exit_code = 0
    try:
        while not stop.is_set():
            if stop.wait(delay):
                break
            try:
                snapshot = collector.collect()
            except Exception:
                log.exception("Failed to collect system metrics")
                if once:
                    return 1
                continue

            published = publisher.publish_snapshot(snapshot)
            if once:
                if published != target_count:
                    log.error(
                        "Only %d of %d MQTT targets accepted the message",
                        published,
                        target_count,
                    )
                    exit_code = 1
                break
            if published != target_count and publisher.is_connected():
                if published == 0:
                    log.warning("No MQTT target accepted the message")
                else:
                    log.warning(
                        "Only %d of %d MQTT targets accepted the message",
                        published,
                        target_count,
                    )
    finally:
        publisher.stop()

    if stop.is_set() and not once:
        log.info("Stopped")
    return exit_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Monitor macOS system activity and publish JSON over MQTT."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help=f"path to the YAML configuration (default: {DEFAULT_CONFIG_PATH})",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="collect and publish one sample, then exit",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the JSON snapshot to stdout instead of publishing it",
    )
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="validate the configuration and exit",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="enable debug logging",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {VERSION}")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    try:
        config = load_config(args.config)
    except ConfigError as exc:
        log.error("%s", exc)
        return 2

    if args.check_config:
        print(config_summary(config))
        return 0

    try:
        return run_monitor(config, once=args.once, dry_run=args.dry_run)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
