"""
================================================================================
POLAR-AERO OMEGA v7 — ATMOSPHERIC GRAPHICS, DOPPLER SKYVIEW, VERTICAL SOUNDING
& AI-SYNTHESIZED TELEMETRY WORKBENCH (polar_omega_v7.py)

Pedagogical & Engineering Architecture:
  This application demonstrates how real-time meteorological observation APIs,
  composite Doppler radar tile pyramids, astrodynamical orbital propagation,
  stateful digital signal processing (DSP), computational fluid/thermodynamic
  diagnostics, custom QPainter scientific visualization pipelines, and modern
  structured-output LLM reasoning are decoupled cleanly across QThreads.

  Subsystems:
    1. AtmosphericPhysics (Pure Numerical Core):
         - Tetens / Magnus saturation vapor pressure, dew point, & VPD
         - Mixing ratio (w), specific humidity (q), virtual temperature (Tv)
         - Bolton (1980) Lifting Condensation Level (LCL) height & temperature
         - Potential (theta) & equivalent potential temperature (theta_e)
         - Environment Canada / NWS wind-chill index
         - Geostrophic / Coriolis parameter f = 2 * Omega * sin(phi)
         - Marshall-Palmer Z-R radar reflectivity to precipitation rate
         - Beer-Lambert cloud optical depth & slant transmittance
         - Hydrostatic hypsometric vertical sounding reconstruction (1000-200 hPa)
         - Pure-Python Marching Squares isobar isoline extraction

    2. WeatherFeedWorker (QThread):
         - Ingests live surface + multi-layer hourly observations from Open-Meteo
           (/v1/forecast), including low/mid/high cloud decks and 100 m wind shear.
         - Thread-safe TTL disk/memory caching with NaN/None resilience.

    3. DopplerSkyViewWorker (QThread):
         - Fetches RainViewer public Weather Maps API past-2h composite radar
           frames (Universal Blue, smoothed+snow, z <= 7) aligned pixel-for-pixel
           onto NASA GIBS Blue Marble (GoogleMapsCompatible_Level8) or darkened
           OpenStreetMap tiles, plus optional RainViewer radar coverage masks.

    4. SimulationEngine (QThread):
         - Fuses live observations (or synthetic climatology) with interactive
           Cold-As-Ice Emitter bias controls.
         - Propagates Skyfield WGS84 EarthSatellite ephemerides, topocentric
           alt/az, range, free-space path loss (FSPL), and carrier Doppler shift.
         - Synthesizes a 21-channel sensor tensor (fs = 500 Hz), applies stateful
           4th-order Butterworth SOS bandpass filtering, Hann-windowed Welch PSD,
           and vectorized Omega / 132.EmYY4Dd286+91 complexity transforms.

    5. AIAnalystWorker (QThread):
         - Hot-reconfigurable Google GenAI SDK (>=2.3.0) Interactions API client
           with strict flat Pydantic schema constrained decoding.
         - Supports stateful multi-turn synoptic context chaining via
           previous_interaction_id (automatically reset on station switch) and
           graceful deterministic local heuristic fallback offline.

    6. PersistenceWorker (QThread):
         - Dedicated SQLite WAL batch writer, JSONL stream, rotating file logger,
           and UDP JSON telemetry broadcast socket.

    7. Custom Scientific Graphics Renderers (QPainter + PyQtGraph):
         - SkyViewCanvas: Circular Doppler radar dome, animated wind advection
           particles, PPI sweep beam, coverage blind-spot mask, emitter plume,
           and live Skyfield satellite reticle.
         - SynopticWeatherRenderer: Mesoscale 2D Eulerian grid rendering smooth
           thermal gradients, Marching-Squares isobars, baroclinic frontal
           boundaries, RK2 wind streamlines, and live AI synoptic risk overlays.
         - AtmosphericSoundingCanvas: Pressure-altitude thermodynamic diagram
           (T / Td curves, LCL, freezing isotherm, multi-layer cloud decks) paired
           with vertical wind-shear vectors.

Note: Visualizes real public weather, radar, and orbital data fused with
interactive numerical simulation and bias modeling. Software cannot physically
emit cold, ice, or RF energy, nor modify real-world weather.
================================================================================
"""

from __future__ import annotations

import argparse
from collections import deque
import csv
from dataclasses import astuple, dataclass, fields
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
import queue
import socket
import sqlite3
import sys
import threading
import time
from typing import Callable, Optional
import urllib.error
import urllib.request

import numpy as np
from PyQt6.QtCore import QPointF, QRectF, Qt, QThread, QTimer, pyqtSignal, pyqtSlot
from PyQt6.QtGui import (
    QBrush,
    QColor,
    QFont,
    QImage,
    QLinearGradient,
    QPainter,
    QPainterPath,
    QPen,
    QPolygonF,
    QRadialGradient,
)
from PyQt6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QCheckBox,
    QComboBox,
    QDial,
    QDialog,
    QDialogButtonBox,
    QDoubleSpinBox,
    QFileDialog,
    QFormLayout,
    QFrame,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPlainTextEdit,
    QPushButton,
    QScrollArea,
    QSlider,
    QSpinBox,
    QSplitter,
    QTabWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)
import pyqtgraph as pg
from scipy import signal
from skyfield.api import EarthSatellite, load, wgs84

# Optional Google GenAI + Pydantic integration (graceful local heuristic fallback)
try:
    from google import genai
    from pydantic import BaseModel

    class TelemetryAdvice(BaseModel):
        """Flat, universally required JSON schema for reliable constrained decoding."""

        summary: str
        synoptic_analysis: str
        weather_risk_level: str
        duty_shift: float
        forecast_trend: str
        projected_24h_wc_delta_c: float
        recommended_action: str

    GENAI_AVAILABLE = True
except Exception:  # pragma: no cover
    genai = None
    TelemetryAdvice = None
    GENAI_AVAILABLE = False


# ==============================================================================
# 1. PHYSICAL CONSTANTS, API ENDPOINTS & STYLING
# ==============================================================================

APP_USER_AGENT = "PolarAeroOmegaWorkbench/7.0 (academic atmospheric telemetry simulator)"
CACHE_DIR = Path.home() / ".polar_omega_v7_cache"

DEFAULT_DB_PATH = "polar_arctic_omega_telemetry_v7.db"
DEFAULT_LOG_PATH = "polar_omega_communicator_v7.log"
DEFAULT_JSONL_PATH = "polar_omega_stream_v7.jsonl"
DEFAULT_UDP_HOST = "127.0.0.1"
DEFAULT_UDP_PORT = 50505
DEFAULT_GEMINI_MODEL = "gemini-4-hydrogen"

# Verified late-2026 active Gemini model IDs
SUPPORTED_GEMINI_MODELS: tuple[str, ...] = (
    "gemini-4-hydrogen",
    "gemini-helium",
    "gemini-3.8-flash",
    "gemini-3.5-flash-lite",
    "gemini-4-neon",
)

# Public Meteorological & Geospatial Endpoints
RAINVIEWER_MANIFEST_URL = "https://api.rainviewer.com/public/weather-maps.json"
RAINVIEWER_COLOR_UNIVERSAL_BLUE = 2  # Post Jan 2026 public color scheme
RAINVIEWER_OPTIONS = "1_1"  # Smoothed (1) + snow separation (1)
RAINVIEWER_MAX_ZOOM = 7  # Public API maximum zoom limit

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
NASA_GIBS_BLUEMARBLE_TMPL = (
    "https://gibs.earthdata.nasa.gov/wmts/epsg3857/best/"
    "BlueMarble_NextGeneration/default/GoogleMapsCompatible_Level8/{z}/{y}/{x}.jpeg"
)
OSM_TILE_TMPL = "https://tile.openstreetmap.org/{z}/{x}/{y}.png"

# Universal Physical Constants (SI)
SPEED_OF_LIGHT_M_S = 299_792_458.0
EARTH_OMEGA_RAD_S = 7.292115e-5
GRAVITY_M_S2 = 9.80665
R_DRY_AIR = 287.058       # J / (kg·K)
C_P_DRY_AIR = 1004.7      # J / (kg·K)
LATENT_HEAT_VAP = 2.501e6 # J / kg
KAPPA_DRY = R_DRY_AIR / C_P_DRY_AIR  # ~0.2857
EPSILON_MOLAR = 0.62198   # M_water / M_dry

# Signal & Telemetry Parameters
SFREQ = 500.0
N_CHANNELS = 21
CHUNK_DURATION_S = 1.5
BATCH_SIZE = 10
HISTORY_LEN = 240
AI_EVAL_INTERVAL = 5

PROFILE_TAGS: tuple[str, ...] = (
    "ROUTE_ALPHA_01",
    "ROUTE_BETA_02",
    "ROUTE_GAMMA_03",
    "ROUTE_DELTA_04",
    "ROUTE_LOCAL_00",
)

ANTENNA_PULSE_SEQ: tuple[str, ...] = ("IN", "OUT", "OUT", "IN")

GLOBAL_NODES: dict[str, tuple[float, float]] = {
    "ARCTIC_INUVIK_POLAR": (68.3607, -133.5238),
    "ARCTIC_SVALBARD_HORIZON": (78.2232, 15.6267),
    "ARCTIC_ALERT_NUNAVUT": (82.5018, -62.3481),
    "ARCTIC_TROMSO_FJORD": (69.6492, 18.9553),
    "PACIFIC_VANCOUVER_COAST": (49.2827, -123.1207),
    "ATLANTIC_REYKJAVIK_FJORD": (64.1466, -21.9426),
    "GREENLAND_THULE_ICE": (76.5312, -68.7032),
    "ANTARCTIC_MCMURDO_RIDGE": (-77.8419, 166.6863),
    "ANTARCTIC_VOSTOK_PLATEAU": (-78.4645, 106.8373),
    "SIBERIA_YAKUTSK_PERMAFROST": (62.0397, 129.7422),
}

DEFAULT_TLES: list[tuple[str, str, str]] = [
    (
        "ISS (ZARYA)",
        "1 25544U 98067A   26085.51234567  .00016717  00000-0  10270-3 0  9993",
        "2 25544  51.6416  30.2981 0005423 147.2351 213.0882 15.49415352445121",
    ),
    (
        "NOAA-19 (REF)",
        "1 33591U 09005A   26085.50000000  .00000056  00000-0  34125-4 0  9992",
        "2 33591  99.1456 120.4567 0014234  45.1234 315.1234 14.12345678912345",
    ),
    (
        "METOP-B (REF)",
        "1 38771U 12049A   26085.40000000  .00000045  00000-0  28143-4 0  9990",
        "2 38771  98.7123  45.1234 0001234 120.1234 240.1234 14.21345678912345",
    ),
]

WMO_CODES: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Depositing rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    56: "Light freezing drizzle",
    57: "Dense freezing drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    66: "Light freezing rain",
    67: "Heavy freezing rain",
    71: "Slight snow fall",
    73: "Moderate snow fall",
    75: "Heavy snow fall",
    77: "Snow grains",
    80: "Slight rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    85: "Slight snow showers",
    86: "Heavy snow showers",
    95: "Thunderstorm",
    96: "Thunderstorm w/ slight hail",
    99: "Thunderstorm w/ heavy hail",
}

RISK_COLORS: dict[str, str] = {
    "LOW": "#45ff9e",
    "MODERATE": "#5ee2ff",
    "ELEVATED": "#ffd166",
    "HIGH": "#ff8f4a",
    "EXTREME": "#ff4d6d",
}

DARK_QSS = """
QMainWindow, QWidget {
    background-color: #090e14;
    color: #d7e4f2;
    font-family: "Segoe UI", "Inter", "Consolas", sans-serif;
    font-size: 11px;
}
QGroupBox {
    border: 1px solid #1c2c3d;
    border-radius: 6px;
    margin-top: 8px;
    padding: 8px 6px 6px 6px;
    font-weight: 600;
    color: #6bc8f5;
}
QGroupBox#ApiBox {
    border: 1px solid #276484;
    background-color: #0c1925;
    color: #66e6ff;
}
QGroupBox#LiveBox {
    border: 1px solid #235c4f;
    background-color: #0b1b18;
    color: #5cf2c8;
}
QGroupBox::title {
    subcontrol-origin: margin;
    left: 10px;
    padding: 0 4px;
}
QFrame#KpiCard {
    background-color: #101924;
    border: 1px solid #1e3347;
    border-radius: 6px;
}
QFrame#DialCard {
    background-color: #0e1620;
    border: 1px solid #1a2a3b;
    border-radius: 6px;
}
QPushButton {
    background-color: #162332;
    border: 1px solid #2a445d;
    border-radius: 4px;
    padding: 5px 8px;
    color: #dce9f6;
    font-weight: 600;
}
QPushButton:hover {
    background-color: #1f334a;
    border-color: #4aa6e2;
}
QPushButton:checked {
    background-color: #0e4a60;
    border-color: #36d6f5;
    color: #e8fcff;
}
QPushButton#MasterRunBtn:checked {
    background-color: #125d3a;
    border-color: #3de091;
    color: #e9fff4;
}
QPushButton#ConnectBtn {
    background-color: #134056;
    border-color: #39bce6;
    color: #e4f9ff;
}
QComboBox, QSpinBox, QDoubleSpinBox, QLineEdit {
    background-color: #0d151f;
    border: 1px solid #273c52;
    border-radius: 4px;
    padding: 4px 6px;
    color: #e6f0f9;
}
QPlainTextEdit, QTableWidget {
    background-color: #0b1118;
    border: 1px solid #1d2d3e;
    border-radius: 4px;
    gridline-color: #192634;
}
QHeaderView::section {
    background-color: #131f2b;
    color: #7ccaf5;
    border: 1px solid #1d2d3e;
    padding: 4px;
    font-weight: 600;
}
QTabWidget::pane {
    border: 1px solid #1d2d3e;
    border-radius: 4px;
}
QTabBar::tab {
    background-color: #101822;
    color: #8ca5bc;
    padding: 6px 11px;
    border: 1px solid #1d2d3e;
    border-bottom: none;
    border-top-left-radius: 4px;
    border-top-right-radius: 4px;
    margin-right: 2px;
}
QTabBar::tab:selected {
    background-color: #172738;
    color: #62d8ff;
    font-weight: 600;
}
QStatusBar {
    background-color: #0d141c;
    border-top: 1px solid #1d2d3e;
    color: #8fb8d8;
}
"""


# ==============================================================================
# 2. DATA CONTRACTS (IMMUTABLE DATACLASSES)
# ==============================================================================

@dataclass(frozen=True)
class EmitterControls:
    """Snapshot of all GUI control states passed atomically to SimulationEngine."""

    node_name: str = "ARCTIC_INUVIK_POLAR"
    satellite_mode: str = "AUTO_MAX_EL"
    auto_cycle_nodes: bool = False
    use_live_weather: bool = True
    pulse_mode: str = "AUTO"
    filter_enabled: bool = True
    filter_low_hz: float = 0.8
    filter_high_hz: float = 48.0
    temp_offset_c: float = 0.0
    cold_emitter_bias_c: float = -6.0
    wind_speed_kmh: float = 28.0
    grey_opacity_bias_pct: float = 0.0
    moisture_bias_pct: float = 0.0
    pressure_anomaly_hpa: float = 0.0
    carrier_offset_mhz: float = 0.0
    manual_duty_override: bool = False
    manual_duty_ratio: float = 0.50
    max_duty_slew: float = 0.04
    polar_gain: float = 1.6
    harmonic_freq_hz: float = 12.0
    gate_freq_hz: float = 10.0
    cadence_ms: int = 1000
    forecast_horizon_h: int = 72
    ai_enabled: bool = True
    ai_stateful: bool = True
    ai_interval: int = AI_EVAL_INTERVAL
    udp_enabled: bool = True
    recording_enabled: bool = True


@dataclass(frozen=True)
class LiveWeatherObs:
    """Parsed live observation and 7-day multi-layer hourly payload from Open-Meteo."""

    node_name: str
    lat: float
    lon: float
    fetched_utc: str
    temp_c: float
    apparent_c: float
    dew_point_c: float
    rh_pct: float
    pressure_msl_hpa: float
    surface_pressure_hpa: float
    cloud_cover_pct: float
    cloud_low_pct: float
    cloud_mid_pct: float
    cloud_high_pct: float
    wind_speed_kmh: float
    wind_dir_deg: float
    wind_speed_100m_kmh: float
    wind_dir_100m_deg: float
    wind_gusts_kmh: float
    precip_mm: float
    rain_mm: float
    snowfall_cm: float
    shortwave_wm2: float
    weather_code: int
    hourly_hours: np.ndarray
    hourly_wc_c: np.ndarray
    hourly_cloud_pct: np.ndarray


@dataclass(frozen=True)
class VerticalProfile:
    """Hydrostatic pressure-level profile (1000 hPa -> 200 hPa) for sounding render."""

    pressure_hpa: np.ndarray
    altitude_km: np.ndarray
    temp_c: np.ndarray
    dew_point_c: np.ndarray
    wind_speed_kmh: np.ndarray
    wind_dir_deg: np.ndarray
    lcl_pressure_hpa: float
    lcl_altitude_km: float
    lcl_temp_c: float
    freezing_alt_km: Optional[float]
    low_cloud_pct: float
    mid_cloud_pct: float
    high_cloud_pct: float


@dataclass(frozen=True)
class AIAdviceBundle:
    """Structured synoptic analysis returned by Gemini Interactions API or local model."""

    summary: str
    synoptic_analysis: str
    risk_level: str
    duty_shift: float
    trend: str
    wc_delta_24h_c: float
    recommended_action: str
    mode_badge: str
    interaction_id: str


@dataclass(frozen=True)
class TelemetryPacket:
    """Flat, SQLite/JSONL/UDP-serializable telemetry record."""

    utc_timestamp: str
    node_location: str
    data_source_mode: str
    antenna_pulse_state: str
    profile_tag: str
    satellite_identifier: str
    sub_satellite_latitude: float
    sub_satellite_longitude: float
    topocentric_elevation: float
    topocentric_azimuth: float
    orbital_range_km: float
    doppler_shift_khz: float
    ambient_temp_c: float
    arctic_wind_chill_c: float
    dew_point_c: float
    vapor_pressure_hpa: float
    vpd_hpa: float
    mixing_ratio_g_kg: float
    air_density_kg_m3: float
    theta_k: float
    theta_e_k: float
    lcl_altitude_m: float
    coriolis_f_s1: float
    sky_grey_opacity_pct: float
    cloud_optical_depth: float
    solar_transmittance: float
    atmospheric_moisture_rh: float
    barometric_pressure_hpa: float
    wind_speed_kmh: float
    wind_dir_deg: float
    radar_frame_utc: str
    radar_dbz_est: float
    rain_rate_mm_h: float
    carrier_freq_mhz: float
    wavelength_m: float
    fspl_db: float
    transistor_duty_ratio: float
    spectral_peak_hz: float
    e21_spatial_energy: float
    x3_spectral_moment: float
    bc2x_coupling_coeff: float
    bd_dynamics_peak: float
    omega_acid_complexity: float
    algo_132_em_yy_4dd: float
    forecast_24h_wc_c: float
    forecast_72h_wc_c: float
    ai_risk_level: str
    ai_trend: str
    ai_learning_summary: str
    ai_recommended_duty_shift: float


PACKET_FIELDS: tuple[str, ...] = tuple(f.name for f in fields(TelemetryPacket))
INSERT_SQL = (
    f"INSERT INTO polar_telemetry_stream ({', '.join(PACKET_FIELDS)}) "
    f"VALUES ({', '.join('?' for _ in PACKET_FIELDS)})"
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS polar_telemetry_stream (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    utc_timestamp TEXT NOT NULL,
    node_location TEXT NOT NULL,
    data_source_mode TEXT NOT NULL,
    antenna_pulse_state TEXT NOT NULL,
    profile_tag TEXT NOT NULL,
    satellite_identifier TEXT NOT NULL,
    sub_satellite_latitude REAL,
    sub_satellite_longitude REAL,
    topocentric_elevation REAL,
    topocentric_azimuth REAL,
    orbital_range_km REAL,
    doppler_shift_khz REAL,
    ambient_temp_c REAL,
    arctic_wind_chill_c REAL,
    dew_point_c REAL,
    vapor_pressure_hpa REAL,
    vpd_hpa REAL,
    mixing_ratio_g_kg REAL,
    air_density_kg_m3 REAL,
    theta_k REAL,
    theta_e_k REAL,
    lcl_altitude_m REAL,
    coriolis_f_s1 REAL,
    sky_grey_opacity_pct REAL,
    cloud_optical_depth REAL,
    solar_transmittance REAL,
    atmospheric_moisture_rh REAL,
    barometric_pressure_hpa REAL,
    wind_speed_kmh REAL,
    wind_dir_deg REAL,
    radar_frame_utc TEXT,
    radar_dbz_est REAL,
    rain_rate_mm_h REAL,
    carrier_freq_mhz REAL,
    wavelength_m REAL,
    fspl_db REAL,
    transistor_duty_ratio REAL,
    spectral_peak_hz REAL,
    e21_spatial_energy REAL,
    x3_spectral_moment REAL,
    bc2x_coupling_coeff REAL,
    bd_dynamics_peak REAL,
    omega_acid_complexity REAL,
    algo_132_em_yy_4dd REAL,
    forecast_24h_wc_c REAL,
    forecast_72h_wc_c REAL,
    ai_risk_level TEXT,
    ai_trend TEXT,
    ai_learning_summary TEXT,
    ai_recommended_duty_shift REAL
);
CREATE INDEX IF NOT EXISTS idx_polar_v7_ts_node
    ON polar_telemetry_stream(utc_timestamp, node_location);
"""


@dataclass(frozen=True)
class SatelliteSnapshot:
    name: str
    sub_lat: float
    sub_lon: float
    alt_deg: float
    az_deg: float
    range_km: float
    doppler_khz: float
    fspl_db: float
    track_lons: np.ndarray
    track_lats: np.ndarray


@dataclass(frozen=True)
class ForecastBundle:
    hours: np.ndarray
    wc_median: np.ndarray
    wc_low: np.ndarray
    wc_high: np.ndarray
    grey_proj: np.ndarray
    omega_proj: np.ndarray
    live_hours: np.ndarray
    live_wc: np.ndarray


@dataclass(frozen=True)
class SkyViewBundle:
    node_name: str
    lat: float
    lon: float
    zoom: int
    basemap_kind: str
    basemap_img: Optional[QImage]
    coverage_mask: Optional[QImage]
    radar_frames: list[tuple[str, QImage]]
    status_text: str


@dataclass(frozen=True)
class CycleBundle:
    cycle: int
    packet: TelemetryPacket
    t_axis: np.ndarray
    ch_preview: np.ndarray
    gate_wave: np.ndarray
    freqs: np.ndarray
    psd_db: np.ndarray
    ch_rms: np.ndarray
    sat_snapshots: list[SatelliteSnapshot]
    forecast: ForecastBundle
    vertical_profile: VerticalProfile
    live_obs: Optional[LiveWeatherObs]
    ai_advice: AIAdviceBundle


# ==============================================================================
# 3. ATMOSPHERIC PHYSICS, NUMERICAL METHODS & GEOSPATIAL HELPERS
# ==============================================================================

class AtmosphericPhysics:
    """Collection of classical thermodynamic, radiative, and dynamical equations."""

    @staticmethod
    def saturation_vapor_pressure_hpa(temp_c: float) -> float:
        """Alduchov–Eskridge (1996) Magnus formulation over water/supercooled liquid."""
        return 6.1094 * math.exp((17.625 * temp_c) / (temp_c + 243.04))

    @classmethod
    def dew_point_and_vp(cls, temp_c: float, rh_pct: float) -> tuple[float, float, float]:
        """Returns (dew_point_C, vapor_pressure_hPa, vapor_pressure_deficit_hPa)."""
        rh = max(1.0, min(100.0, rh_pct))
        a, b = 17.625, 243.04
        e_s = cls.saturation_vapor_pressure_hpa(temp_c)
        e_act = e_s * (rh / 100.0)
        vpd = max(0.0, e_s - e_act)
        gamma = math.log(rh / 100.0) + ((a * temp_c) / (b + temp_c))
        td = (b * gamma) / max(a - gamma, 1e-6)
        return td, e_act, vpd

    @staticmethod
    def mixing_ratio_and_q(pressure_hpa: float, vp_hpa: float) -> tuple[float, float]:
        """Returns (mixing_ratio_g_per_kg, specific_humidity_kg_per_kg)."""
        denom = max(10.0, pressure_hpa - vp_hpa)
        w = EPSILON_MOLAR * (vp_hpa / denom)  # kg/kg
        q = w / (1.0 + w)
        return w * 1000.0, q

    @staticmethod
    def virtual_temp_and_density(temp_c: float, pressure_hpa: float, q_kg_kg: float) -> tuple[float, float]:
        """Ideal gas law with moisture correction: p = rho * R_d * T_v."""
        t_k = temp_c + 273.15
        tv_k = t_k * (1.0 + 0.61 * q_kg_kg)
        rho = (pressure_hpa * 100.0) / max(1.0, R_DRY_AIR * tv_k)
        return tv_k, rho

    @staticmethod
    def lcl_bolton_1980(temp_c: float, rh_pct: float) -> tuple[float, float]:
        """Bolton (1980) empirical Lifting Condensation Level (T_LCL_C, z_LCL_m)."""
        t_k = temp_c + 273.15
        rh = max(1.0, min(100.0, rh_pct))
        denom = (1.0 / max(t_k - 55.0, 50.0)) - (math.log(rh / 100.0) / 2840.0)
        t_lcl_k = (1.0 / max(denom, 1e-6)) + 55.0
        t_lcl_c = min(temp_c, t_lcl_k - 273.15)
        # Dry adiabatic lapse (~9.8 K/km) approximation to cloud base height
        z_lcl_m = max(0.0, (temp_c - t_lcl_c) * 125.0)
        return t_lcl_c, z_lcl_m

    @staticmethod
    def potential_temperatures(
        temp_c: float, pressure_hpa: float, w_kg_kg: float, t_lcl_c: float
    ) -> tuple[float, float]:
        """Dry potential temp theta (K) and Bolton equivalent potential temp theta_e (K)."""
        t_k = temp_c + 273.15
        p0 = 1000.0
        theta = t_k * ((p0 / max(100.0, pressure_hpa)) ** KAPPA_DRY)
        t_lcl_k = max(150.0, t_lcl_c + 273.15)
        w_g = w_kg_kg * 1000.0
        exp_term = ((3.376 / t_lcl_k) - 0.00254) * w_g * (1.0 + 0.00081 * w_g)
        theta_e = theta * math.exp(max(-1.0, min(2.0, exp_term)))
        return theta, theta_e

    @staticmethod
    def wind_chill_c(temp_c: float, wind_kmh: float) -> float:
        """Environment Canada / NWS Wind Chill formula (valid T <= 10 C, V >= 4.8 km/h)."""
        if temp_c > 10.0 or wind_kmh < 4.8:
            return temp_c
        v016 = wind_kmh**0.16
        return 13.12 + (0.6215 * temp_c) - (11.37 * v016) + (0.3965 * temp_c * v016)

    @staticmethod
    def wind_uv_from_met(speed_kmh: float, dir_deg: float) -> tuple[float, float]:
        """Converts meteorological wind (FROM direction, km/h) to Cartesian (u, v) m/s."""
        s_ms = speed_kmh / 3.6
        rad = math.radians(dir_deg)
        return -s_ms * math.sin(rad), -s_ms * math.cos(rad)

    @staticmethod
    def coriolis_parameter(lat_deg: float) -> float:
        """Coriolis parameter f = 2 * Omega * sin(latitude) in s^-1."""
        return 2.0 * EARTH_OMEGA_RAD_S * math.sin(math.radians(lat_deg))

    @staticmethod
    def cloud_optical_depth_and_transmittance(cloud_pct: float, zenith_deg: float = 68.0) -> tuple[float, float]:
        """Beer-Lambert attenuation through a parameterized cloud slab."""
        c_frac = max(0.01, min(0.998, cloud_pct / 100.0))
        tau = max(0.05, -math.log(max(1.0 - c_frac, 0.01)) * 0.45)
        mu = max(0.15, math.cos(math.radians(zenith_deg)))
        trans = math.exp(-tau / mu)
        return tau, trans

    @staticmethod
    def marshall_palmer_rain_rate(dbz: float, a: float = 200.0, b: float = 1.6) -> float:
        """Inverts Z = a * R^b (mm/h) from radar reflectivity Z = 10^(dBZ/10)."""
        if dbz < 12.0:
            return 0.0
        z_lin = 10.0 ** (dbz / 10.0)
        return float((z_lin / a) ** (1.0 / b))

    @staticmethod
    def fspl_db(range_km: float, freq_mhz: float) -> float:
        """Free-space path loss: 20 log10(d_km) + 20 log10(f_MHz) + 32.44."""
        return 20.0 * math.log10(max(0.01, range_km)) + 20.0 * math.log10(max(1.0, freq_mhz)) + 32.44

    @classmethod
    def hypsometric_profile(
        cls,
        sfc_temp_c: float,
        sfc_rh_pct: float,
        sfc_press_hpa: float,
        low_cloud_pct: float,
        mid_cloud_pct: float,
        high_cloud_pct: float,
        wind10_kmh: float,
        wind10_dir_deg: float,
        wind100_kmh: float,
        wind100_dir_deg: float,
    ) -> VerticalProfile:
        """
        Reconstructs a physically consistent vertical thermodynamic & wind profile
        from 1000 hPa to 200 hPa using the hypsometric equation, dry/moist lapse
        rates, and cloud-deck saturation constraints.
        """
        p_sfc = max(350.0, sfc_press_hpa)
        p_levels = np.array(
            [1000, 950, 925, 900, 850, 800, 750, 700, 650, 600, 550, 500, 450, 400, 350, 300, 250, 200],
            dtype=np.float64,
        )
        t_lcl_c, z_lcl_m = cls.lcl_bolton_1980(sfc_temp_c, sfc_rh_pct)
        z_lcl_km = z_lcl_m / 1000.0
        p_lcl = p_sfc * math.exp(-z_lcl_m / max(6000.0, R_DRY_AIR * (sfc_temp_c + 273.15) / GRAVITY_M_S2))

        temps = np.empty_like(p_levels)
        dew_pts = np.empty_like(p_levels)
        alts_km = np.empty_like(p_levels)
        w_spd = np.empty_like(p_levels)
        w_dir = np.empty_like(p_levels)

        td_sfc, _, _ = cls.dew_point_and_vp(sfc_temp_c, sfc_rh_pct)
        gamma_dry = 9.4    # K/km near boundary layer
        gamma_moist = 6.2  # K/km upper troposphere average
        scale_h_km = (R_DRY_AIR * max(200.0, sfc_temp_c + 273.15) / GRAVITY_M_S2) / 1000.0

        for idx, p in enumerate(p_levels):
            z_km = max(0.0, scale_h_km * math.log(p_sfc / p))
            alts_km[idx] = z_km
            if z_km <= z_lcl_km:
                t_z = sfc_temp_c - gamma_dry * z_km
                td_z = td_sfc - 1.8 * z_km
            else:
                # Subtle polar boundary-layer inversion if very cold at surface
                inv = 3.2 * math.exp(-((z_km - 0.6) ** 2) / 0.25) if sfc_temp_c < -15.0 else 0.0
                t_z = (sfc_temp_c - gamma_dry * z_lcl_km) - gamma_moist * (z_km - z_lcl_km) + inv
                # Narrow dew-point depression inside observed cloud decks
                deck_frac = low_cloud_pct if z_km < 2.2 else (mid_cloud_pct if z_km < 6.2 else high_cloud_pct)
                dep = max(0.6, (100.0 - deck_frac) * 0.14 + (z_km * 0.4))
                td_z = t_z - dep

            temps[idx] = max(-78.0, t_z)
            dew_pts[idx] = min(temps[idx], max(-88.0, td_z))

            # Wind shear ramp (10 m -> 100 m -> polar jet core near 300 hPa)
            if z_km <= 0.12:
                w_spd[idx] = wind10_kmh
                w_dir[idx] = wind10_dir_deg
            elif z_km <= 0.9:
                w_spd[idx] = wind100_kmh + (z_km - 0.12) * 18.0
                w_dir[idx] = (wind100_dir_deg + (z_km * 12.0)) % 360.0
            else:
                jet_boost = 78.0 * math.exp(-((z_km - 9.2) ** 2) / 14.0)
                w_spd[idx] = wind100_kmh + 14.0 + jet_boost
                w_dir[idx] = (wind100_dir_deg + min(55.0, z_km * 6.0)) % 360.0

        # Locate 0 °C freezing level crossing (if surface is above freezing)
        freezing_alt: Optional[float] = None
        for i in range(len(temps) - 1):
            if temps[i] >= 0.0 >= temps[i + 1]:
                denom = temps[i] - temps[i + 1]
                frac = 0.0 if abs(denom) < 1e-6 else temps[i] / denom
                freezing_alt = float(alts_km[i] + frac * (alts_km[i + 1] - alts_km[i]))
                break

        return VerticalProfile(
            pressure_hpa=p_levels,
            altitude_km=alts_km,
            temp_c=temps,
            dew_point_c=dew_pts,
            wind_speed_kmh=w_spd,
            wind_dir_deg=w_dir,
            lcl_pressure_hpa=float(p_lcl),
            lcl_altitude_km=float(z_lcl_km),
            lcl_temp_c=float(t_lcl_c),
            freezing_alt_km=freezing_alt,
            low_cloud_pct=low_cloud_pct,
            mid_cloud_pct=mid_cloud_pct,
            high_cloud_pct=high_cloud_pct,
        )


def marching_squares_isolines(
    field: np.ndarray,
    levels: list[float],
    x_coords: np.ndarray,
    y_coords: np.ndarray,
) -> list[tuple[float, list[tuple[float, float, float, float]]]]:
    """
    Pure-NumPy/Python Marching Squares contour extractor.
    Returns a list of (level_value, [(x1, y1, x2, y2), ...]) segment tuples.
    Eliminates external dependencies on Matplotlib for crisp QPainter isobars.
    """
    ny, nx = field.shape
    case_edges: dict[int, list[tuple[int, int]]] = {
        0: [],
        1: [(3, 0)],
        2: [(0, 1)],
        3: [(3, 1)],
        4: [(1, 2)],
        5: [(3, 2), (0, 1)],
        6: [(0, 2)],
        7: [(3, 2)],
        8: [(3, 2)],
        9: [(0, 2)],
        10: [(3, 0), (1, 2)],
        11: [(1, 2)],
        12: [(3, 1)],
        13: [(0, 1)],
        14: [(3, 0)],
        15: [],
    }

    def interp(a: float, b: float, va: float, vb: float, lv: float) -> float:
        d = vb - va
        t = 0.5 if abs(d) < 1e-12 else (lv - va) / d
        t = max(0.0, min(1.0, t))
        return a + t * (b - a)

    output: list[tuple[float, list[tuple[float, float, float, float]]]] = []
    for lv in levels:
        segs: list[tuple[float, float, float, float]] = []
        for j in range(ny - 1):
            y0, y1 = float(y_coords[j]), float(y_coords[j + 1])
            for i in range(nx - 1):
                v00 = float(field[j, i])
                v10 = float(field[j, i + 1])
                v11 = float(field[j + 1, i + 1])
                v01 = float(field[j + 1, i])
                idx = (1 if v00 >= lv else 0) | (2 if v10 >= lv else 0) | (4 if v11 >= lv else 0) | (8 if v01 >= lv else 0)
                edges = case_edges[idx]
                if not edges:
                    continue
                x0, x1 = float(x_coords[i]), float(x_coords[i + 1])
                pts = {
                    0: (interp(x0, x1, v00, v10, lv), y0),
                    1: (x1, interp(y0, y1, v10, v11, lv)),
                    2: (interp(x0, x1, v01, v11, lv), y1),
                    3: (x0, interp(y0, y1, v00, v01, lv)),
                }
                for e_a, e_b in edges:
                    xa, ya = pts[e_a]
                    xb, yb = pts[e_b]
                    segs.append((xa, ya, xb, yb))
        output.append((lv, segs))
    return output


def split_antimeridian(lons: np.ndarray, lats: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    if lons.size < 2:
        return lons, lats
    jumps = np.where(np.abs(np.diff(lons)) > 180.0)[0] + 1
    if jumps.size == 0:
        return lons, lats
    return np.insert(lons, jumps, np.nan), np.insert(lats, jumps, np.nan)


def latlon_to_tile_float(lat: float, lon: float, zoom: int) -> tuple[float, float]:
    lat_c = max(-85.05112878, min(85.05112878, lat))
    n = 2**zoom
    x = ((lon + 180.0) / 360.0) * n
    lat_rad = math.radians(lat_c)
    y = (1.0 - math.asinh(math.tan(lat_rad)) / math.pi) * 0.5 * n
    return x, y


def safe_float(val: object, fallback: float) -> float:
    try:
        if val is None:
            return fallback
        return float(val)
    except (TypeError, ValueError):
        return fallback


def fetch_url_cached(url: str, ttl_seconds: float, timeout: float = 10.0) -> bytes:
    """Thread-safe HTTP downloader with SHA-256 disk caching and stale fallback."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()[:24]
    cache_path = CACHE_DIR / f"{digest}.bin"
    if cache_path.exists():
        age = time.time() - cache_path.stat().st_mtime
        if age <= ttl_seconds:
            return cache_path.read_bytes()

    req = urllib.request.Request(url, headers={"User-Agent": APP_USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read()
        tmp_path = cache_path.with_suffix(".tmp")
        tmp_path.write_bytes(data)
        tmp_path.replace(cache_path)
        return data
    except Exception:
        if cache_path.exists():
            return cache_path.read_bytes()
        raise


def darken_basemap(img: QImage) -> QImage:
    """Vectorized NumPy conversion of light OSM tiles into dark polar radar mode."""
    argb = img.convertToFormat(QImage.Format.Format_ARGB32)
    ptr = argb.bits()
    ptr.setsize(argb.sizeInBytes())
    arr = np.frombuffer(ptr, dtype=np.uint8).reshape((argb.height(), argb.width(), 4)).copy()
    b = arr[:, :, 0].astype(np.float32)
    g = arr[:, :, 1].astype(np.float32)
    r = arr[:, :, 2].astype(np.float32)
    inv = 255.0 - (0.299 * r + 0.587 * g + 0.114 * b)
    arr[:, :, 2] = np.clip(inv * 0.13 + 5.0, 0, 255).astype(np.uint8)
    arr[:, :, 1] = np.clip(inv * 0.23 + 11.0, 0, 255).astype(np.uint8)
    arr[:, :, 0] = np.clip(inv * 0.34 + 19.0, 0, 255).astype(np.uint8)
    arr[:, :, 3] = 255
    out = QImage(arr.data, argb.width(), argb.height(), argb.bytesPerLine(), QImage.Format.Format_ARGB32)
    return out.copy()


def estimate_mean_dbz_near_center(radar_img: Optional[QImage]) -> float:
    """Estimates peak reflectivity intensity indicator from rendered Universal Blue tile."""
    if radar_img is None or radar_img.isNull():
        return 0.0
    img = radar_img.convertToFormat(QImage.Format.Format_ARGB32)
    w, h = img.width(), img.height()
    cx, cy = w // 2, h // 2
    r = max(14, min(w, h) // 9)
    vals: list[float] = []
    for y in range(max(0, cy - r), min(h, cy + r), 3):
        for x in range(max(0, cx - r), min(w, cx + r), 3):
            c = img.pixelColor(x, y)
            if c.alpha() > 25:
                lum = (0.30 * c.red() + 0.59 * c.green() + 0.11 * c.blue()) / 255.0
                vals.append(10.0 + lum * 55.0)
    return float(np.percentile(vals, 85)) if vals else 0.0


def compute_omega_and_132(
    tensor: np.ndarray,
    sfreq: float,
    alt_deg: float,
    wc_c: float,
    sky_opacity: float,
    moisture_rh: float,
    duty_ratio: float,
) -> tuple[float, float, float, float, float, float, float, np.ndarray, np.ndarray]:
    """Vectorized Welch PSD + spatial/spectral Omega & 132.EmYY4Dd286+91 transforms."""
    clean = np.nan_to_num(tensor, nan=0.0, posinf=0.0, neginf=0.0)
    nperseg = min(512, clean.shape[1])
    freqs, psd = signal.welch(clean[0], fs=sfreq, window="hann", nperseg=nperseg)
    psd_db = 10.0 * np.log10(np.maximum(psd, 1e-24))
    peak_hz = float(freqs[int(np.argmax(psd))])

    e21 = float(np.mean(clean * clean))
    q75, q25 = np.percentile(clean, [75, 25])
    x3 = float(q75 - q25)
    bc2x = float(np.std(clean) / (np.mean(np.abs(clean)) + 1e-12))
    bd = float(np.max(clean) - np.min(clean))
    polar_weight = (
        1.0
        + (abs(wc_c) * 0.001)
        + (0.002 * max(0.0, alt_deg))
        + (0.25 * duty_ratio)
        + (0.0015 * sky_opacity)
    )
    omega = float(((e21 * x3 * bc2x * polar_weight) + (21.0 * bd * bd)) * 1e12)

    em = np.sqrt(np.mean(np.square(clean), axis=1))
    yy = np.mean(np.abs(np.gradient(clean, axis=1)), axis=1) * (1.0 + moisture_rh * 0.01)
    d4 = np.mean(np.abs(np.diff(clean, n=4, axis=1)), axis=1)
    raw_132 = np.mean(132.0 * (em * yy) * (4.0 * d4)) * 1e18
    algo_132 = float(raw_132 + (286.0 * (polar_weight * 1e-2)) + 91.0)
    return peak_hz, e21, x3, bc2x, bd, omega, algo_132, freqs, psd_db


def compute_long_term_forecast(
    wc_hist: list[float],
    grey_hist: list[float],
    omega_hist: list[float],
    horizon_h: int,
    ai_wc_delta_c: float,
    live_obs: Optional[LiveWeatherObs],
    cold_bias_c: float,
) -> ForecastBundle:
    """Damped-trend + diurnal harmonic projection compared against Open-Meteo 7d output."""
    hours = np.linspace(0.0, float(horizon_h), 73)
    if len(wc_hist) >= 6:
        y = np.asarray(wc_hist[-30:], dtype=np.float64)
        x = np.arange(y.size, dtype=np.float64)
        slope = float(np.polyfit(x, y, 1)[0])
        base_wc = float(y[-1])
        sigma = max(1.2, float(np.std(y)))
    else:
        slope = -0.05
        base_wc = wc_hist[-1] if wc_hist else -32.0
        sigma = 2.0

    damping = 1.0 - np.exp(-hours / 36.0)
    diurnal = 2.4 * np.sin((2.0 * np.pi * hours) / 24.0)
    ai_guide = ai_wc_delta_c * (1.0 - np.exp(-hours / 24.0))
    wc_med = base_wc + (slope * 8.0 * damping) + diurnal + ai_guide
    spread = sigma * np.sqrt(1.0 + (hours / 24.0)) * 0.85

    base_grey = grey_hist[-1] if grey_hist else 75.0
    grey_proj = np.clip(base_grey + 4.5 * np.cos((2.0 * np.pi * hours) / 36.0), 5.0, 99.5)
    base_om = omega_hist[-1] if omega_hist else 12.0
    omega_proj = np.maximum(0.1, base_om + (np.abs(wc_med - base_wc) * 0.08))

    if live_obs is not None and live_obs.hourly_hours.size > 0:
        mask = live_obs.hourly_hours <= horizon_h
        l_hrs = live_obs.hourly_hours[mask]
        l_wc = live_obs.hourly_wc_c[mask] + cold_bias_c
    else:
        l_hrs = np.array([], dtype=np.float64)
        l_wc = np.array([], dtype=np.float64)

    return ForecastBundle(
        hours=hours,
        wc_median=wc_med,
        wc_low=wc_med - spread,
        wc_high=wc_med + spread,
        grey_proj=grey_proj,
        omega_proj=omega_proj,
        live_hours=l_hrs,
        live_wc=l_wc,
    )


# ==============================================================================
# 4. ASYNCHRONOUS WORKERS (QTHREADS)
# ==============================================================================

class WeatherFeedWorker(QThread):
    """Fetches real current & multi-layer hourly weather data from Open-Meteo."""

    weather_ready = pyqtSignal(object)  # LiveWeatherObs
    status_msg = pyqtSignal(str)

    def __init__(self) -> None:
        super().__init__()
        self._q: queue.Queue[tuple[str, float, float, bool]] = queue.Queue(maxsize=8)
        self._stop_evt = threading.Event()
        self._cache: dict[str, tuple[float, LiveWeatherObs]] = {}

    def request_node(self, node_name: str, lat: float, lon: float, force: bool = False) -> None:
        try:
            self._q.put_nowait((node_name, lat, lon, force))
        except queue.Full:
            try:
                self._q.get_nowait()
                self._q.put_nowait((node_name, lat, lon, force))
            except queue.Empty:
                pass

    def stop(self) -> None:
        self._stop_evt.set()
        self.wait(3000)

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                node_name, lat, lon, force = self._q.get(timeout=0.3)
            except queue.Empty:
                continue

            now = time.monotonic()
            cached = self._cache.get(node_name)
            if cached and not force and (now - cached[0]) < 180.0:
                self.weather_ready.emit(cached[1])
                continue

            url = (
                f"{OPEN_METEO_URL}?latitude={lat:.4f}&longitude={lon:.4f}"
                "&current=temperature_2m,relative_humidity_2m,dew_point_2m,"
                "apparent_temperature,pressure_msl,surface_pressure,cloud_cover,"
                "wind_speed_10m,wind_direction_10m,wind_gusts_10m,"
                "precipitation,rain,snowfall,weather_code"
                "&hourly=temperature_2m,wind_speed_10m,wind_direction_10m,"
                "wind_speed_100m,wind_direction_100m,cloud_cover,"
                "cloud_cover_low,cloud_cover_mid,cloud_cover_high,shortwave_radiation"
                "&forecast_days=7&timezone=UTC"
            )
            try:
                raw = fetch_url_cached(url, ttl_seconds=0 if force else 180.0, timeout=10.0)
                data = json.loads(raw.decode("utf-8"))
                cur = data.get("current", {}) or {}
                hr = data.get("hourly", {}) or {}

                temps = hr.get("temperature_2m", []) or []
                winds = hr.get("wind_speed_10m", []) or []
                clouds = hr.get("cloud_cover", []) or []
                c_low = hr.get("cloud_cover_low", []) or []
                c_mid = hr.get("cloud_cover_mid", []) or []
                c_high = hr.get("cloud_cover_high", []) or []
                w100 = hr.get("wind_speed_100m", []) or []
                wd100 = hr.get("wind_direction_100m", []) or []
                swr = hr.get("shortwave_radiation", []) or []

                n = min(len(temps), len(winds), len(clouds))
                if n > 0:
                    h_hours = np.arange(n, dtype=np.float64)
                    h_wc = np.array(
                        [
                            AtmosphericPhysics.wind_chill_c(
                                safe_float(temps[i], -10.0), safe_float(winds[i], 10.0)
                            )
                            for i in range(n)
                        ],
                        dtype=np.float64,
                    )
                    h_cl = np.array([safe_float(clouds[i], 50.0) for i in range(n)], dtype=np.float64)
                else:
                    h_hours = np.array([], dtype=np.float64)
                    h_wc = np.array([], dtype=np.float64)
                    h_cl = np.array([], dtype=np.float64)

                # Index hour closest to current UTC hour for vertical deck / 100m shear
                cur_hr_idx = min(max(0, datetime.now(timezone.utc).hour), max(0, n - 1))
                cloud_tot = safe_float(cur.get("cloud_cover"), 50.0)
                wind10 = safe_float(cur.get("wind_speed_10m"), 15.0)
                wdir10 = safe_float(cur.get("wind_direction_10m"), 270.0)

                obs = LiveWeatherObs(
                    node_name=node_name,
                    lat=lat,
                    lon=lon,
                    fetched_utc=str(cur.get("time", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ"))),
                    temp_c=safe_float(cur.get("temperature_2m"), -12.0),
                    apparent_c=safe_float(cur.get("apparent_temperature"), -18.0),
                    dew_point_c=safe_float(cur.get("dew_point_2m"), -16.0),
                    rh_pct=safe_float(cur.get("relative_humidity_2m"), 76.0),
                    pressure_msl_hpa=safe_float(cur.get("pressure_msl"), 1013.2),
                    surface_pressure_hpa=safe_float(cur.get("surface_pressure"), 1008.0),
                    cloud_cover_pct=cloud_tot,
                    cloud_low_pct=safe_float(c_low[cur_hr_idx] if cur_hr_idx < len(c_low) else None, cloud_tot * 0.6),
                    cloud_mid_pct=safe_float(c_mid[cur_hr_idx] if cur_hr_idx < len(c_mid) else None, cloud_tot * 0.4),
                    cloud_high_pct=safe_float(c_high[cur_hr_idx] if cur_hr_idx < len(c_high) else None, cloud_tot * 0.3),
                    wind_speed_kmh=wind10,
                    wind_dir_deg=wdir10,
                    wind_speed_100m_kmh=safe_float(w100[cur_hr_idx] if cur_hr_idx < len(w100) else None, wind10 * 1.35),
                    wind_dir_100m_deg=safe_float(wd100[cur_hr_idx] if cur_hr_idx < len(wd100) else None, (wdir10 + 14.0) % 360.0),
                    wind_gusts_kmh=safe_float(cur.get("wind_gusts_10m"), wind10 * 1.4),
                    precip_mm=safe_float(cur.get("precipitation"), 0.0),
                    rain_mm=safe_float(cur.get("rain"), 0.0),
                    snowfall_cm=safe_float(cur.get("snowfall"), 0.0),
                    shortwave_wm2=safe_float(swr[cur_hr_idx] if cur_hr_idx < len(swr) else None, 0.0),
                    weather_code=int(safe_float(cur.get("weather_code"), 0)),
                    hourly_hours=h_hours,
                    hourly_wc_c=h_wc,
                    hourly_cloud_pct=h_cl,
                )
                self._cache[node_name] = (now, obs)
                self.weather_ready.emit(obs)
                self.status_msg.emit(
                    f"Open-Meteo obs updated: {node_name} (T={obs.temp_c:.1f}C, MSL={obs.pressure_msl_hpa:.1f}hPa)"
                )
            except Exception as exc:
                self.status_msg.emit(f"Open-Meteo fetch failed ({node_name}): {type(exc).__name__}")


class DopplerSkyViewWorker(QThread):
    """Stitches NASA GIBS / darkened OSM basemaps, RainViewer radar, and coverage mask."""

    skyview_ready = pyqtSignal(object)  # SkyViewBundle
    status_msg = pyqtSignal(str)

    def __init__(self) -> None:
        super().__init__()
        self._q: queue.Queue[tuple[str, float, float, int, str, int, bool]] = queue.Queue(maxsize=4)
        self._stop_evt = threading.Event()
        self._manifest_cache: Optional[tuple[float, dict]] = None

    def request_view(
        self,
        node_name: str,
        lat: float,
        lon: float,
        zoom: int,
        basemap_kind: str,
        frame_count: int = 6,
        force: bool = False,
    ) -> None:
        z = max(2, min(RAINVIEWER_MAX_ZOOM, int(zoom)))
        while True:
            try:
                self._q.put_nowait((node_name, lat, lon, z, basemap_kind, max(1, min(12, frame_count)), force))
                break
            except queue.Full:
                try:
                    self._q.get_nowait()
                except queue.Empty:
                    pass

    def stop(self) -> None:
        self._stop_evt.set()
        self.wait(3000)

    def _stitch_3x3_cropped(
        self,
        lat: float,
        lon: float,
        zoom: int,
        tile_fetcher: Callable[[int, int, int], Optional[QImage]],
        tile_size: int = 256,
        out_size: int = 512,
    ) -> QImage:
        fx, fy = latlon_to_tile_float(lat, lon, zoom)
        cx_tile, cy_tile = int(math.floor(fx)), int(math.floor(fy))
        sub_px = (fx - cx_tile) * tile_size
        sub_py = (fy - cy_tile) * tile_size
        n = 2**zoom

        canvas = QImage(tile_size * 3, tile_size * 3, QImage.Format.Format_ARGB32)
        canvas.fill(Qt.GlobalColor.transparent)
        painter = QPainter(canvas)
        for dy in (-1, 0, 1):
            ty = cy_tile + dy
            if ty < 0 or ty >= n:
                continue
            for dx in (-1, 0, 1):
                tx = (cx_tile + dx) % n
                tile_img = tile_fetcher(zoom, tx, ty)
                if tile_img is not None and not tile_img.isNull():
                    if tile_img.width() != tile_size or tile_img.height() != tile_size:
                        tile_img = tile_img.scaled(
                            tile_size,
                            tile_size,
                            Qt.AspectRatioMode.IgnoreAspectRatio,
                            Qt.TransformationMode.SmoothTransformation,
                        )
                    painter.drawImage((dx + 1) * tile_size, (dy + 1) * tile_size, tile_img)
        painter.end()

        crop_x = max(0, min(canvas.width() - out_size, int(round(tile_size + sub_px - out_size * 0.5))))
        crop_y = max(0, min(canvas.height() - out_size, int(round(tile_size + sub_py - out_size * 0.5))))
        return canvas.copy(crop_x, crop_y, out_size, out_size)

    def _load_qimage_url(self, url: str, ttl_seconds: float) -> Optional[QImage]:
        try:
            raw = fetch_url_cached(url, ttl_seconds=ttl_seconds, timeout=9.0)
            img = QImage()
            if img.loadFromData(raw):
                return img
        except Exception:
            return None
        return None

    def _get_rainviewer_manifest(self, force: bool) -> Optional[dict]:
        now = time.monotonic()
        if not force and self._manifest_cache and (now - self._manifest_cache[0]) < 300.0:
            return self._manifest_cache[1]
        try:
            raw = fetch_url_cached(RAINVIEWER_MANIFEST_URL, ttl_seconds=0 if force else 300.0, timeout=10.0)
            manifest = json.loads(raw.decode("utf-8"))
            self._manifest_cache = (now, manifest)
            return manifest
        except Exception:
            return self._manifest_cache[1] if self._manifest_cache else None

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                node_name, lat, lon, zoom, basemap_kind, frame_count, force = self._q.get(timeout=0.3)
            except queue.Empty:
                continue

            self.status_msg.emit(f"Fetching SkyView ({basemap_kind}, z={zoom}, {frame_count} frames)...")
            basemap_img: Optional[QImage] = None
            base_note = "Grid"

            if basemap_kind == "NASA_GIBS":
                def fetch_gibs(z: int, tx: int, ty: int) -> Optional[QImage]:
                    return self._load_qimage_url(
                        NASA_GIBS_BLUEMARBLE_TMPL.format(z=z, y=ty, x=tx), ttl_seconds=30 * 86400
                    )
                basemap_img = self._stitch_3x3_cropped(lat, lon, zoom, fetch_gibs)
                base_note = "NASA GIBS"
            elif basemap_kind == "OSM_DARK":
                def fetch_osm(z: int, tx: int, ty: int) -> Optional[QImage]:
                    raw_tile = self._load_qimage_url(
                        OSM_TILE_TMPL.format(z=z, x=tx, y=ty), ttl_seconds=7 * 86400
                    )
                    return darken_basemap(raw_tile) if raw_tile is not None else None
                basemap_img = self._stitch_3x3_cropped(lat, lon, zoom, fetch_osm)
                base_note = "OSM Dark"

            radar_frames: list[tuple[str, QImage]] = []
            coverage_mask: Optional[QImage] = None
            radar_note = "Radar offline"
            manifest = self._get_rainviewer_manifest(force)

            if manifest and isinstance(manifest.get("radar"), dict):
                host = str(manifest.get("host", "https://tilecache.rainviewer.com")).rstrip("/")

                def fetch_cov(z: int, tx: int, ty: int, h_url: str = host) -> Optional[QImage]:
                    url = f"{h_url}/v2/coverage/0/256/{z}/{tx}/{ty}/0/0_0.png"
                    return self._load_qimage_url(url, ttl_seconds=7 * 86400)

                coverage_mask = self._stitch_3x3_cropped(lat, lon, zoom, fetch_cov)

                past = (manifest["radar"].get("past", []) or [])[-frame_count:]
                for frame in past:
                    if self._stop_evt.is_set():
                        break
                    ts_epoch = int(frame.get("time", 0))
                    path = str(frame.get("path", "")).strip()
                    if not path:
                        continue
                    ts_str = datetime.fromtimestamp(ts_epoch, tz=timezone.utc).strftime("%H:%MZ")

                    def fetch_rv(z: int, tx: int, ty: int, p: str = path, h_url: str = host) -> Optional[QImage]:
                        url = (
                            f"{h_url}{p}/256/{z}/{tx}/{ty}/"
                            f"{RAINVIEWER_COLOR_UNIVERSAL_BLUE}/{RAINVIEWER_OPTIONS}.png"
                        )
                        return self._load_qimage_url(url, ttl_seconds=600.0)

                    frame_img = self._stitch_3x3_cropped(lat, lon, zoom, fetch_rv)
                    radar_frames.append((ts_str, frame_img))

                if radar_frames:
                    radar_note = f"{len(radar_frames)} frames ({radar_frames[0][0]}–{radar_frames[-1][0]})"
                else:
                    radar_note = "No frames"

            status = f"{base_note} | RainViewer: {radar_note}"
            self.skyview_ready.emit(
                SkyViewBundle(
                    node_name=node_name,
                    lat=lat,
                    lon=lon,
                    zoom=zoom,
                    basemap_kind=basemap_kind,
                    basemap_img=basemap_img,
                    coverage_mask=coverage_mask,
                    radar_frames=radar_frames,
                    status_text=status,
                )
            )
            self.status_msg.emit(f"SkyView ready for {node_name}: {status}")


class PersistenceWorker(QThread):
    """Dedicated SQLite WAL writer, JSONL logger, rotating text logger, and UDP bus."""

    status_msg = pyqtSignal(str)

    def __init__(self, db_path: str, log_path: str, jsonl_path: str, udp_host: str, udp_port: int) -> None:
        super().__init__()
        self.db_path = db_path
        self.log_path = log_path
        self.jsonl_path = jsonl_path
        self.udp_target = (udp_host, udp_port)
        self._q: queue.Queue[tuple[str, object]] = queue.Queue(maxsize=256)
        self._stop_evt = threading.Event()
        self.rows_written = 0

    def enqueue_packet(self, packet: TelemetryPacket, send_udp: bool) -> None:
        try:
            self._q.put_nowait(("packet", (packet, send_udp)))
        except queue.Full:
            pass

    def request_flush(self) -> None:
        try:
            self._q.put_nowait(("flush", None))
        except queue.Full:
            pass

    def stop(self) -> None:
        self._stop_evt.set()
        try:
            self._q.put_nowait(("stop", None))
        except queue.Full:
            pass
        self.wait(3000)

    def run(self) -> None:
        conn = sqlite3.connect(self.db_path)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.executescript(SCHEMA_SQL)
        conn.commit()
        cursor = conn.cursor()

        jsonl_fh = Path(self.jsonl_path).open("a", encoding="utf-8")
        logger = logging.getLogger("PolarOmegaV7")
        logger.setLevel(logging.INFO)
        logger.handlers.clear()
        handler = RotatingFileHandler(self.log_path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
        logger.addHandler(handler)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        pending: list[tuple] = []

        def flush_db() -> None:
            if pending:
                cursor.executemany(INSERT_SQL, pending)
                conn.commit()
                self.rows_written += len(pending)
                pending.clear()
                self.status_msg.emit(f"SQLite WAL flushed ({self.rows_written} rows total)")

        try:
            while not self._stop_evt.is_set() or not self._q.empty():
                try:
                    kind, payload = self._q.get(timeout=0.25)
                except queue.Empty:
                    continue
                if kind == "stop":
                    break
                if kind == "flush":
                    flush_db()
                    continue

                packet, send_udp = payload  # type: ignore[misc]
                pending.append(astuple(packet))
                if len(pending) >= BATCH_SIZE:
                    flush_db()

                raw_json = json.dumps({f: getattr(packet, f) for f in PACKET_FIELDS}, separators=(",", ":"))
                jsonl_fh.write(raw_json + "\n")
                jsonl_fh.flush()

                if send_udp:
                    try:
                        sock.sendto(raw_json.encode("utf-8"), self.udp_target)
                    except OSError:
                        pass

                logger.info(
                    "src=%s node=%s wc=%.1fC dbz=%.1f risk=%s trend=%s duty=%.3f",
                    packet.data_source_mode,
                    packet.node_location,
                    packet.arctic_wind_chill_c,
                    packet.radar_dbz_est,
                    packet.ai_risk_level,
                    packet.ai_trend,
                    packet.transistor_duty_ratio,
                )
        finally:
            flush_db()
            conn.close()
            jsonl_fh.close()
            sock.close()
            handler.close()


class AIAnalystWorker(QThread):
    """
    Hot-reconfigurable Gemini Interactions API analyst (google-genai >= 2.3.0).
    Uses the steps-based schema and polymorphic response_format JSON object.
    """

    advice_ready = pyqtSignal(object)  # AIAdviceBundle
    auth_status = pyqtSignal(bool, str)

    def __init__(self, model_name: str, initial_key: str = "") -> None:
        super().__init__()
        self._lock = threading.Lock()
        self.model_name = model_name
        self._client = None
        self._last_interaction_id: Optional[str] = None
        self._last_node: str = ""
        self._q: queue.Queue[tuple[str, list[dict[str, float]], int, bool, bool]] = queue.Queue(maxsize=1)
        self._stop_evt = threading.Event()

        key = initial_key.strip() or os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY") or ""
        if key:
            self.configure_client_async(key, model_name, verify=False)

    def reset_context(self) -> None:
        with self._lock:
            self._last_interaction_id = None

    def configure_client_async(self, api_key: str, model_name: str, verify: bool = True) -> None:
        threading.Thread(target=self._configure_impl, args=(api_key, model_name, verify), daemon=True).start()

    def _configure_impl(self, api_key: str, model_name: str, verify: bool) -> None:
        clean_key = api_key.strip()
        clean_model = model_name.strip() or DEFAULT_GEMINI_MODEL
        if not GENAI_AVAILABLE:
            with self._lock:
                self._client = None
            self.auth_status.emit(False, "google-genai / pydantic missing — local heuristic")
            return
        if not clean_key:
            with self._lock:
                self._client = None
                self.model_name = clean_model
                self._last_interaction_id = None
            self.auth_status.emit(False, "No API key — local heuristic active")
            return
        try:
            new_client = genai.Client(api_key=clean_key)
            if verify:
                new_client.interactions.create(
                    model=clean_model,
                    input="Respond OK",
                    store=False,
                    generation_config={"max_output_tokens": 8},
                )
            with self._lock:
                self._client = new_client
                self.model_name = clean_model
                self._last_interaction_id = None
            self.auth_status.emit(True, f"Connected ({clean_model})")
        except Exception as exc:
            self.auth_status.emit(False, f"Auth/Model error: {type(exc).__name__}")

    def submit_window(
        self, node_name: str, window: list[dict[str, float]], horizon_h: int, use_cloud: bool, stateful: bool
    ) -> None:
        while True:
            try:
                self._q.put_nowait((node_name, window, horizon_h, use_cloud, stateful))
                break
            except queue.Full:
                try:
                    self._q.get_nowait()
                except queue.Empty:
                    pass

    def stop(self) -> None:
        self._stop_evt.set()
        self.wait(3000)

    @staticmethod
    def _extract_output_text(interaction: object) -> str:
        """Extracts text from output_text convenience property or steps[] array."""
        txt = getattr(interaction, "output_text", None)
        if isinstance(txt, str) and txt.strip():
            return txt
        steps = getattr(interaction, "steps", None) or []
        for step in reversed(steps):
            if getattr(step, "type", "") == "model_output":
                content = getattr(step, "content", None) or []
                for part in content:
                    p_txt = getattr(part, "text", None)
                    if isinstance(p_txt, str) and p_txt.strip():
                        return p_txt
        raise ValueError("Empty model_output text in interaction response")

    def _local_heuristic(self, node_name: str, window: list[dict[str, float]], reason: str) -> AIAdviceBundle:
        avg_wc = float(np.mean([h["wind_chill_c"] for h in window]))
        avg_op = float(np.mean([h["sky_opacity_pct"] for h in window]))
        avg_dbz = float(np.mean([h["radar_dbz"] for h in window]))
        avg_p = float(np.mean([h["pressure_hpa"] for h in window]))
        shift = float(np.clip(((avg_op - 80.0) * 0.002) - ((avg_wc + 40.0) * 0.001), -0.10, 0.10))
        wc_delta = float(np.clip(-0.08 * (avg_op - 70.0), -8.0, 4.0))

        if avg_wc <= -40.0 or avg_dbz >= 45.0:
            risk = "EXTREME"
        elif avg_wc <= -28.0 or avg_dbz >= 35.0:
            risk = "HIGH"
        elif avg_wc <= -18.0 or avg_p < 995.0:
            risk = "ELEVATED"
        elif avg_op >= 75.0:
            risk = "MODERATE"
        else:
            risk = "LOW"

        trend = "COOLING" if wc_delta < -1.0 else ("WARMING" if wc_delta > 1.0 else "STABLE")
        return AIAdviceBundle(
            summary=f"{reason} | {node_name}: WC={avg_wc:.1f}C Grey={avg_op:.0f}%",
            synoptic_analysis=(
                f"MSL pressure averaging {avg_p:.1f} hPa with {avg_op:.0f}% cloud opacity "
                f"and {avg_dbz:.1f} dBZ center reflectivity proxy."
            ),
            risk_level=risk,
            duty_shift=round(shift, 4),
            trend=trend,
            wc_delta_24h_c=round(wc_delta, 2),
            recommended_action="Monitor wind-chill advection and radar cell motion.",
            mode_badge="LOCAL",
            interaction_id="",
        )

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                node_name, window, horizon_h, use_cloud, stateful = self._q.get(timeout=0.25)
            except queue.Empty:
                continue
            if not window:
                continue

            with self._lock:
                client = self._client
                model = self.model_name
                if node_name != self._last_node:
                    self._last_interaction_id = None
                    self._last_node = node_name
                prev_id = self._last_interaction_id if stateful else None

            if not use_cloud or client is None:
                reason = "Heuristic" if client is None else "AI paused"
                self.advice_ready.emit(self._local_heuristic(node_name, window, reason))
                continue

            prompt = (
                "You are a synoptic meteorologist and RF telemetry professor. "
                f"Station: {node_name}. Forecast horizon: {horizon_h}h. "
                f"Rolling observations JSON: {json.dumps(window)}. "
                "Return strict JSON matching the schema: "
                "summary (<18 words), synoptic_analysis (1 crisp sentence on pressure/clouds/stability), "
                "weather_risk_level (LOW|MODERATE|ELEVATED|HIGH|EXTREME), "
                "duty_shift (float in [-0.10, 0.10]), "
                "forecast_trend (COOLING|STABLE|WARMING|STORMING), "
                "projected_24h_wc_delta_c (float in [-12, 8]), "
                "recommended_action (<16 words)."
            )
            try:
                kwargs: dict[str, object] = {
                    "model": model,
                    "input": prompt,
                    "store": stateful,
                    "response_format": {
                        "type": "text",
                        "mime_type": "application/json",
                        "schema": TelemetryAdvice.model_json_schema(),
                    },
                }
                if stateful and prev_id:
                    kwargs["previous_interaction_id"] = prev_id

                interaction = client.interactions.create(**kwargs)
                raw_json = self._extract_output_text(interaction)
                parsed = TelemetryAdvice.model_validate_json(raw_json)
                inter_id = str(getattr(interaction, "id", "") or "")
                if stateful and inter_id:
                    with self._lock:
                        self._last_interaction_id = inter_id

                risk = parsed.weather_risk_level.strip().upper()
                if risk not in RISK_COLORS:
                    risk = "MODERATE"
                trend = parsed.forecast_trend.strip().upper()
                if trend not in ("COOLING", "STABLE", "WARMING", "STORMING"):
                    trend = "STABLE"

                bundle = AIAdviceBundle(
                    summary=parsed.summary.strip()[:140],
                    synoptic_analysis=parsed.synoptic_analysis.strip()[:220],
                    risk_level=risk,
                    duty_shift=round(float(np.clip(parsed.duty_shift, -0.10, 0.10)), 4),
                    trend=trend,
                    wc_delta_24h_c=round(float(np.clip(parsed.projected_24h_wc_delta_c, -12.0, 8.0)), 2),
                    recommended_action=parsed.recommended_action.strip()[:140],
                    mode_badge=f"LIVE:{model}",
                    interaction_id=inter_id,
                )
                self.advice_ready.emit(bundle)
            except Exception as exc:
                self.advice_ready.emit(self._local_heuristic(node_name, window, f"Fallback({type(exc).__name__})"))


class SimulationEngine(QThread):
    """Fuses real weather, satellite propagation, DSP synthesis, and thermodynamic state."""

    cycle_ready = pyqtSignal(object)  # CycleBundle
    log_event = pyqtSignal(str)

    def __init__(
        self,
        initial_controls: EmitterControls,
        ai_worker: AIAnalystWorker,
        persister: PersistenceWorker,
    ) -> None:
        super().__init__()
        self._lock = threading.Lock()
        self._controls = initial_controls
        self._ai_worker = ai_worker
        self._persister = persister

        self._stop_evt = threading.Event()
        self._paused = False
        self._wake_evt = threading.Event()
        self._rng = np.random.default_rng()

        self._ai_history: deque[dict[str, float]] = deque(maxlen=16)
        self._wc_hist: list[float] = []
        self._grey_hist: list[float] = []
        self._omega_hist: list[float] = []
        self._live_weather_map: dict[str, LiveWeatherObs] = {}
        self._radar_frame_utc = "N/A"
        self._radar_dbz_est = 0.0

        self._ai_advice = AIAdviceBundle(
            summary="Analyst ready — connect Gemini key or run local heuristic.",
            synoptic_analysis="Awaiting initial atmospheric window.",
            risk_level="LOW",
            duty_shift=0.0,
            trend="STABLE",
            wc_delta_24h_c=-0.5,
            recommended_action="Select a locality to inspect live Doppler & sounding.",
            mode_badge="LOCAL",
            interaction_id="",
        )
        self._prev_duty = 0.50

        self._ts = load.timescale(builtin=True)
        self._satellites: list[EarthSatellite] = [
            EarthSatellite(l1, l2, name, self._ts) for name, l1, l2 in DEFAULT_TLES
        ]

        self._n_times = int(SFREQ * CHUNK_DURATION_S)
        self._t_vec = np.linspace(0.0, CHUNK_DURATION_S, self._n_times, endpoint=False)
        self._filter_cfg: tuple[float, float] = (0.0, 0.0)
        self._sos: Optional[np.ndarray] = None
        self._zi: Optional[np.ndarray] = None
        self._rebuild_filter(initial_controls.filter_low_hz, initial_controls.filter_high_hz)

        self._node_keys = list(GLOBAL_NODES.keys())
        self._cycle = 0
        self._track_cache_cycle = -999
        self._track_cache_node = ""
        self._cached_tracks: dict[str, tuple[np.ndarray, np.ndarray]] = {}

    def update_controls(self, controls: EmitterControls) -> None:
        with self._lock:
            self._controls = controls

    def set_live_weather(self, obs: LiveWeatherObs) -> None:
        with self._lock:
            self._live_weather_map[obs.node_name] = obs

    def set_radar_meta(self, frame_utc: str, dbz_est: float) -> None:
        with self._lock:
            self._radar_frame_utc = frame_utc
            self._radar_dbz_est = dbz_est

    def set_ai_advice(self, bundle: AIAdviceBundle) -> None:
        with self._lock:
            self._ai_advice = bundle

    def register_custom_node(self, node_name: str, lat: float, lon: float) -> None:
        GLOBAL_NODES[node_name] = (lat, lon)
        with self._lock:
            if node_name not in self._node_keys:
                self._node_keys.append(node_name)

    def set_paused(self, paused: bool) -> None:
        with self._lock:
            self._paused = paused
        self._wake_evt.set()

    def trigger_ai_now(self) -> None:
        with self._lock:
            ctrl = self._controls
            window = list(self._ai_history)
        if window:
            self._ai_worker.submit_window(
                ctrl.node_name, window, ctrl.forecast_horizon_h, ctrl.ai_enabled, ctrl.ai_stateful
            )
            self.log_event.emit("Manual synoptic AI briefing queued.")

    def replace_satellites(self, tle_triplets: list[tuple[str, str, str]]) -> list[str]:
        sats = [EarthSatellite(l1, l2, name, self._ts) for name, l1, l2 in tle_triplets]
        with self._lock:
            self._satellites = sats
            self._track_cache_cycle = -999
        names = [s.name for s in sats]
        self.log_event.emit(f"Loaded {len(sats)} TLE satellite(s): {', '.join(names)}")
        return names

    def get_satellite_names(self) -> list[str]:
        with self._lock:
            return [s.name for s in self._satellites]

    def stop(self) -> None:
        self._stop_evt.set()
        self._wake_evt.set()
        self.wait(3000)

    def _rebuild_filter(self, low_hz: float, high_hz: float) -> None:
        nyq = SFREQ * 0.5
        lo = max(0.2, min(low_hz, nyq - 2.0))
        hi = max(lo + 1.0, min(high_hz, nyq - 0.5))
        sos = signal.butter(4, [lo, hi], btype="bandpass", fs=SFREQ, output="sos")
        self._sos = sos
        self._zi = np.zeros((sos.shape[0], N_CHANNELS, 2), dtype=np.float64)
        self._filter_cfg = (low_hz, high_hz)

    def _compute_sat_snapshots(
        self,
        sats: list[EarthSatellite],
        lat: float,
        lon: float,
        dt_utc: datetime,
        node_key: str,
        carrier_mhz: float,
    ) -> list[SatelliteSnapshot]:
        t = self._ts.from_datetime(dt_utc)
        observer = wgs84.latlon(lat, lon)

        if self._track_cache_node != node_key or (self._cycle - self._track_cache_cycle) >= 12:
            future_dts = [dt_utc + timedelta(minutes=m) for m in range(0, 96, 3)]
            t_arr = self._ts.from_datetimes(future_dts)
            new_cache: dict[str, tuple[np.ndarray, np.ndarray]] = {}
            for sat in sats:
                sub = wgs84.subpoint_of(sat.at(t_arr))
                new_cache[sat.name] = split_antimeridian(
                    np.asarray(sub.longitude.degrees, dtype=np.float64),
                    np.asarray(sub.latitude.degrees, dtype=np.float64),
                )
            self._cached_tracks = new_cache
            self._track_cache_cycle = self._cycle
            self._track_cache_node = node_key

        snapshots: list[SatelliteSnapshot] = []
        for sat in sats:
            topo = (sat - observer).at(t)
            alt, az, dist = topo.altaz()
            sp = wgs84.subpoint_of(sat.at(t))
            pos = topo.xyz.km
            vel = topo.velocity.km_per_s
            range_rate = float(np.dot(pos, vel) / (np.linalg.norm(pos) + 1e-12))
            doppler_khz = -(range_rate * 1000.0 / SPEED_OF_LIGHT_M_S) * carrier_mhz * 1000.0
            range_km = float(dist.km)
            tlons, tlats = self._cached_tracks.get(sat.name, (np.array([]), np.array([])))
            snapshots.append(
                SatelliteSnapshot(
                    name=sat.name,
                    sub_lat=float(sp.latitude.degrees),
                    sub_lon=float(sp.longitude.degrees),
                    alt_deg=float(alt.degrees),
                    az_deg=float(az.degrees),
                    range_km=range_km,
                    doppler_khz=doppler_khz,
                    fspl_db=AtmosphericPhysics.fspl_db(range_km, carrier_mhz),
                    track_lons=tlons,
                    track_lats=tlats,
                )
            )
        return snapshots

    def run(self) -> None:
        while not self._stop_evt.is_set():
            cycle_start = time.monotonic()
            with self._lock:
                paused = self._paused
                ctrl = self._controls
                sats = list(self._satellites)
                ai_bundle = self._ai_advice
                live_map = dict(self._live_weather_map)
                radar_ts = self._radar_frame_utc
                radar_dbz = self._radar_dbz_est

            if paused:
                self._wake_evt.wait(0.15)
                self._wake_evt.clear()
                continue

            self._cycle += 1
            dt_utc = datetime.now(tz=timezone.utc)
            node_name = (
                self._node_keys[self._cycle % len(self._node_keys)]
                if ctrl.auto_cycle_nodes
                else ctrl.node_name
            )
            lat, lon = GLOBAL_NODES.get(node_name, (68.3607, -133.5238))
            carrier_mhz = 137.5 + ctrl.carrier_offset_mhz

            snapshots = self._compute_sat_snapshots(sats, lat, lon, dt_utc, node_name, carrier_mhz)
            active_sat = (
                max(snapshots, key=lambda s: s.alt_deg)
                if ctrl.satellite_mode == "AUTO_MAX_EL"
                else next((s for s in snapshots if s.name == ctrl.satellite_mode), snapshots[0])
            )
            pulse_state = (
                ANTENNA_PULSE_SEQ[(self._cycle - 1) % len(ANTENNA_PULSE_SEQ)]
                if ctrl.pulse_mode == "AUTO"
                else ctrl.pulse_mode
            )
            profile_tag = PROFILE_TAGS[(self._cycle - 1) % len(PROFILE_TAGS)]
            live_obs = live_map.get(node_name) if ctrl.use_live_weather else None

            if live_obs is not None:
                data_mode = "LIVE_OM+BIAS"
                base_temp = live_obs.temp_c
                eff_wind = max(0.0, live_obs.wind_speed_kmh)
                wind_dir = live_obs.wind_dir_deg
                w100_spd = live_obs.wind_speed_100m_kmh
                w100_dir = live_obs.wind_dir_100m_deg
                base_rh = live_obs.rh_pct
                base_cloud = live_obs.cloud_cover_pct
                c_low, c_mid, c_high = live_obs.cloud_low_pct, live_obs.cloud_mid_pct, live_obs.cloud_high_pct
                base_press = live_obs.pressure_msl_hpa
                sfc_press = live_obs.surface_pressure_hpa
            else:
                data_mode = "SYNTHETIC"
                lat_f = abs(lat) / 90.0
                diurnal_t = 3.2 * math.sin(2.0 * math.pi * (dt_utc.hour + dt_utc.minute / 60.0) / 24.0)
                base_temp = (-38.0 * lat_f) + 8.0 + diurnal_t + float(self._rng.normal(0.0, 0.35))
                eff_wind = max(0.0, ctrl.wind_speed_kmh + float(self._rng.normal(0.0, 1.2)))
                wind_dir = (self._cycle * 4.5 + abs(lon)) % 360.0
                w100_spd, w100_dir = eff_wind * 1.35, (wind_dir + 15.0) % 360.0
                base_rh = 72.0 + 18.0 * lat_f + float(self._rng.normal(0.0, 1.2))
                base_cloud = 62.0 + 24.0 * math.sin(self._cycle * 0.09)
                c_low, c_mid, c_high = base_cloud * 0.85, base_cloud * 0.60, base_cloud * 0.45
                base_press = 1009.0 + 9.0 * math.cos(self._cycle * 0.05)
                sfc_press = base_press - 4.0

            # Full thermodynamic calculation stack
            ambient_temp = base_temp + ctrl.temp_offset_c + ctrl.cold_emitter_bias_c
            wc_val = AtmosphericPhysics.wind_chill_c(ambient_temp, eff_wind)
            rh_val = float(np.clip(base_rh + ctrl.moisture_bias_pct, 5.0, 100.0))
            dew_pt, vp_hpa, vpd_hpa = AtmosphericPhysics.dew_point_and_vp(ambient_temp, rh_val)
            pressure_hpa = max(880.0, base_press + ctrl.pressure_anomaly_hpa)
            w_g_kg, q_kg_kg = AtmosphericPhysics.mixing_ratio_and_q(pressure_hpa, vp_hpa)
            _, rho_air = AtmosphericPhysics.virtual_temp_and_density(ambient_temp, pressure_hpa, q_kg_kg)
            t_lcl_c, z_lcl_m = AtmosphericPhysics.lcl_bolton_1980(ambient_temp, rh_val)
            theta_k, theta_e_k = AtmosphericPhysics.potential_temperatures(
                ambient_temp, pressure_hpa, w_g_kg / 1000.0, t_lcl_c
            )
            coriolis_f = AtmosphericPhysics.coriolis_parameter(lat)
            sky_opacity = float(np.clip(base_cloud + ctrl.grey_opacity_bias_pct, 2.0, 99.8))
            cloud_od, solar_tr = AtmosphericPhysics.cloud_optical_depth_and_transmittance(sky_opacity)
            rain_rate = AtmosphericPhysics.marshall_palmer_rain_rate(radar_dbz)
            wavelength_m = SPEED_OF_LIGHT_M_S / (carrier_mhz * 1e6)

            v_prof = AtmosphericPhysics.hypsometric_profile(
                sfc_temp_c=ambient_temp,
                sfc_rh_pct=rh_val,
                sfc_press_hpa=max(880.0, sfc_press + ctrl.pressure_anomaly_hpa),
                low_cloud_pct=float(np.clip(c_low + ctrl.grey_opacity_bias_pct * 0.8, 0.0, 100.0)),
                mid_cloud_pct=float(np.clip(c_mid + ctrl.grey_opacity_bias_pct * 0.6, 0.0, 100.0)),
                high_cloud_pct=float(np.clip(c_high + ctrl.grey_opacity_bias_pct * 0.4, 0.0, 100.0)),
                wind10_kmh=eff_wind,
                wind10_dir_deg=wind_dir,
                wind100_kmh=w100_spd,
                wind100_dir_deg=w100_dir,
            )

            # Slew-limited duty cycle controller
            target_duty = (
                ctrl.manual_duty_ratio
                if ctrl.manual_duty_override
                else float(np.clip(0.50 + 0.14 * ((sky_opacity - 50.0) / 50.0) + ai_bundle.duty_shift, 0.10, 0.90))
            )
            duty_ratio = float(
                np.clip(
                    self._prev_duty + np.clip(target_duty - self._prev_duty, -ctrl.max_duty_slew, ctrl.max_duty_slew),
                    0.05,
                    0.95,
                )
            )
            self._prev_duty = duty_ratio

            # 21-channel synthetic DSP sensor synthesis + SOS filtering
            t = self._t_vec
            gate_wave = (signal.square(2.0 * np.pi * ctrl.gate_freq_hz * t, duty=duty_ratio) + 1.0) * 0.5
            ch_idx = np.arange(N_CHANNELS, dtype=np.float64)[:, None]
            phases = ch_idx * 0.31 + (self._cycle * 0.17)
            pulse_gain = 1.18 if pulse_state == "IN" else 0.90
            cold_amp = 1.0 + max(0.0, -wc_val) * 0.015
            radar_mod = 1.0 + (radar_dbz / 120.0)
            sig = (
                ctrl.polar_gain
                * pulse_gain
                * cold_amp
                * radar_mod
                * (
                    0.55 * np.sin(2.0 * np.pi * ctrl.harmonic_freq_hz * t[None, :] + phases)
                    + 0.25 * np.sin(2.0 * np.pi * (ctrl.harmonic_freq_hz * 2.15) * t[None, :] - phases * 0.5)
                    + 0.20 * (gate_wave[None, :] - 0.5)
                )
            )
            noise_scale = 0.09 + (sky_opacity / 100.0) * 0.08
            raw_tensor = (sig + self._rng.normal(0.0, noise_scale, size=sig.shape)) * 1e-3

            if ctrl.filter_enabled:
                if (ctrl.filter_low_hz, ctrl.filter_high_hz) != self._filter_cfg:
                    self._rebuild_filter(ctrl.filter_low_hz, ctrl.filter_high_hz)
                proc_tensor, self._zi = signal.sosfilt(self._sos, raw_tensor, axis=1, zi=self._zi)
            else:
                proc_tensor = raw_tensor

            peak_hz, e21, x3, bc2x, bd, omega, algo_132, freqs, psd_db = compute_omega_and_132(
                proc_tensor, SFREQ, active_sat.alt_deg, wc_val, sky_opacity, rh_val, duty_ratio
            )

            self._wc_hist.append(wc_val)
            self._grey_hist.append(sky_opacity)
            self._omega_hist.append(omega)
            if len(self._wc_hist) > HISTORY_LEN:
                self._wc_hist = self._wc_hist[-HISTORY_LEN:]
                self._grey_hist = self._grey_hist[-HISTORY_LEN:]
                self._omega_hist = self._omega_hist[-HISTORY_LEN:]

            forecast = compute_long_term_forecast(
                self._wc_hist,
                self._grey_hist,
                self._omega_hist,
                ctrl.forecast_horizon_h,
                ai_bundle.wc_delta_24h_c,
                live_obs,
                ctrl.cold_emitter_bias_c,
            )
            fc24 = float(forecast.wc_median[int(np.argmin(np.abs(forecast.hours - 24.0)))])
            fc72 = float(forecast.wc_median[int(np.argmin(np.abs(forecast.hours - 72.0)))])

            self._ai_history.append(
                {
                    "wind_chill_c": round(wc_val, 2),
                    "pressure_hpa": round(pressure_hpa, 1),
                    "sky_opacity_pct": round(sky_opacity, 1),
                    "rh_pct": round(rh_val, 1),
                    "lcl_m": round(z_lcl_m, 0),
                    "theta_e_k": round(theta_e_k, 1),
                    "radar_dbz": round(radar_dbz, 1),
                    "wind_kmh": round(eff_wind, 1),
                    "omega": round(omega, 2),
                }
            )
            if ctrl.ai_enabled and self._cycle % max(1, ctrl.ai_interval) == 0:
                self._ai_worker.submit_window(
                    node_name, list(self._ai_history), ctrl.forecast_horizon_h, True, ctrl.ai_stateful
                )

            packet = TelemetryPacket(
                utc_timestamp=dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                node_location=node_name,
                data_source_mode=data_mode,
                antenna_pulse_state=pulse_state,
                profile_tag=profile_tag,
                satellite_identifier=active_sat.name,
                sub_satellite_latitude=round(active_sat.sub_lat, 4),
                sub_satellite_longitude=round(active_sat.sub_lon, 4),
                topocentric_elevation=round(active_sat.alt_deg, 2),
                topocentric_azimuth=round(active_sat.az_deg, 2),
                orbital_range_km=round(active_sat.range_km, 2),
                doppler_shift_khz=round(active_sat.doppler_khz, 3),
                ambient_temp_c=round(ambient_temp, 2),
                arctic_wind_chill_c=round(wc_val, 2),
                dew_point_c=round(dew_pt, 2),
                vapor_pressure_hpa=round(vp_hpa, 3),
                vpd_hpa=round(vpd_hpa, 3),
                mixing_ratio_g_kg=round(w_g_kg, 3),
                air_density_kg_m3=round(rho_air, 4),
                theta_k=round(theta_k, 2),
                theta_e_k=round(theta_e_k, 2),
                lcl_altitude_m=round(z_lcl_m, 1),
                coriolis_f_s1=float(f"{coriolis_f:.4e}"),
                sky_grey_opacity_pct=round(sky_opacity, 2),
                cloud_optical_depth=round(cloud_od, 3),
                solar_transmittance=round(solar_tr, 4),
                atmospheric_moisture_rh=round(rh_val, 2),
                barometric_pressure_hpa=round(pressure_hpa, 2),
                wind_speed_kmh=round(eff_wind, 2),
                wind_dir_deg=round(wind_dir, 1),
                radar_frame_utc=radar_ts,
                radar_dbz_est=round(radar_dbz, 1),
                rain_rate_mm_h=round(rain_rate, 2),
                carrier_freq_mhz=round(carrier_mhz, 4),
                wavelength_m=round(wavelength_m, 4),
                fspl_db=round(active_sat.fspl_db, 2),
                transistor_duty_ratio=round(duty_ratio, 4),
                spectral_peak_hz=round(peak_hz, 2),
                e21_spatial_energy=float(f"{e21:.4e}"),
                x3_spectral_moment=float(f"{x3:.4e}"),
                bc2x_coupling_coeff=round(bc2x, 4),
                bd_dynamics_peak=float(f"{bd:.4e}"),
                omega_acid_complexity=round(omega, 3),
                algo_132_em_yy_4dd=round(algo_132, 3),
                forecast_24h_wc_c=round(fc24, 2),
                forecast_72h_wc_c=round(fc72, 2),
                ai_risk_level=ai_bundle.risk_level,
                ai_trend=ai_bundle.trend,
                ai_learning_summary=ai_bundle.summary,
                ai_recommended_duty_shift=round(ai_bundle.duty_shift, 4),
            )

            if ctrl.recording_enabled:
                self._persister.enqueue_packet(packet, ctrl.udp_enabled)

            ch_rms = np.sqrt(np.mean(np.square(proc_tensor), axis=1)) * 1e3
            self.cycle_ready.emit(
                CycleBundle(
                    cycle=self._cycle,
                    packet=packet,
                    t_axis=t[:300],
                    ch_preview=proc_tensor[:3, :300] * 1e3,
                    gate_wave=gate_wave[:300],
                    freqs=freqs,
                    psd_db=psd_db,
                    ch_rms=ch_rms,
                    sat_snapshots=snapshots,
                    forecast=forecast,
                    vertical_profile=v_prof,
                    live_obs=live_obs,
                    ai_advice=ai_bundle,
                )
            )

            elapsed_ms = (time.monotonic() - cycle_start) * 1000.0
            self._wake_evt.wait(max(0.05, (ctrl.cadence_ms - elapsed_ms) / 1000.0))
            self._wake_evt.clear()


# ==============================================================================
# 5. ADVANCED GRAPHIC RENDERING WIDGETS (QPAINTER SCIENTIFIC CANVAS SUITE)
# ==============================================================================

class SkyViewCanvas(QWidget):
    """Circular composite Doppler SkyView dome with animated Lagrangian particles."""

    def __init__(self, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.setMinimumSize(490, 490)
        self._bundle: Optional[SkyViewBundle] = None
        self._frame_idx = 0
        self._radar_opacity = 0.80
        self._show_ppi = True
        self._show_plume = True
        self._show_sats = True
        self._show_cov_mask = True
        self._sweep_deg = 0.0
        self._wind_dir_deg = 270.0
        self._wind_spd_kmh = 28.0
        self._cloud_pct = 65.0
        self._cold_bias_c = -6.0
        self._wc_c = -25.0
        self._sat_snaps: list[SatelliteSnapshot] = []
        self._node_label = "ARCTIC_INUVIK_POLAR"

        # Normalized dome advection particles (x, y in [-1, 1])
        rng = np.random.default_rng(42)
        self._particles = rng.uniform(-0.9, 0.9, size=(75, 2))
        self._timer = QTimer(self)
        self._timer.timeout.connect(self._tick)
        self._timer.start(65)

    def _tick(self) -> None:
        if self._show_ppi:
            self._sweep_deg = (self._sweep_deg + 3.2) % 360.0
        # Drift tracer particles downwind (meteorological FROM -> TO vector)
        u_ms, v_ms = AtmosphericPhysics.wind_uv_from_met(max(6.0, self._wind_spd_kmh), self._wind_dir_deg)
        scale = 0.0014
        self._particles[:, 0] += u_ms * scale
        self._particles[:, 1] -= v_ms * scale  # screen Y points down
        r2 = self._particles[:, 0] ** 2 + self._particles[:, 1] ** 2
        out = r2 > 0.96
        if np.any(out):
            rng = np.random.default_rng()
            # Respawn near upwind hemisphere edge
            ang = math.atan2(-v_ms, u_ms) + rng.normal(0.0, 1.1, size=int(np.sum(out)))
            rad = rng.uniform(0.65, 0.95, size=int(np.sum(out)))
            self._particles[out, 0] = -np.cos(ang) * rad
            self._particles[out, 1] = np.sin(ang) * rad
        self.update()

    def set_bundle(self, bundle: SkyViewBundle) -> None:
        self._bundle = bundle
        self._frame_idx = max(0, len(bundle.radar_frames) - 1)
        self.update()

    def set_frame_index(self, idx: int) -> None:
        if self._bundle and self._bundle.radar_frames:
            self._frame_idx = idx % len(self._bundle.radar_frames)
            self.update()

    def set_radar_opacity(self, alpha: float) -> None:
        self._radar_opacity = max(0.0, min(1.0, alpha))
        self.update()

    def set_overlays(self, ppi: bool, plume: bool, sats: bool, cov_mask: bool) -> None:
        self._show_ppi, self._show_plume, self._show_sats, self._show_cov_mask = ppi, plume, sats, cov_mask
        self.update()

    def update_live_telemetry(
        self,
        node_label: str,
        wc_c: float,
        wind_dir_deg: float,
        wind_spd_kmh: float,
        cloud_pct: float,
        cold_bias_c: float,
        sat_snaps: list[SatelliteSnapshot],
    ) -> None:
        self._node_label = node_label
        self._wc_c = wc_c
        self._wind_dir_deg = wind_dir_deg
        self._wind_spd_kmh = wind_spd_kmh
        self._cloud_pct = cloud_pct
        self._cold_bias_c = cold_bias_c
        self._sat_snaps = sat_snaps

    def current_frame_info(self) -> tuple[str, float]:
        if self._bundle and self._bundle.radar_frames:
            ts_str, img = self._bundle.radar_frames[self._frame_idx]
            return ts_str, estimate_mean_dbz_near_center(img)
        return "NO_RADAR", 0.0

    def paintEvent(self, _event) -> None:
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing, True)
        p.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform, True)

        w, h = self.width(), self.height()
        side = min(w, h) - 18
        ox, oy = (w - side) * 0.5, (h - side) * 0.5
        cx, cy, radius = w * 0.5, h * 0.5, side * 0.5
        view_rect = QRectF(ox, oy, side, side)
        p.fillRect(self.rect(), QColor("#060b10"))

        clip = QPainterPath()
        clip.addEllipse(view_rect)
        p.save()
        p.setClipPath(clip)

        # 1. Basemap
        p.fillRect(view_rect, QColor("#0c1824"))
        if self._bundle and self._bundle.basemap_img is not None and not self._bundle.basemap_img.isNull():
            p.drawImage(view_rect, self._bundle.basemap_img)

        # 2. Optional RainViewer coverage mask (dark tint over no-radar zones)
        if self._show_cov_mask and self._bundle and self._bundle.coverage_mask is not None:
            p.save()
            p.setOpacity(0.28)
            p.drawImage(view_rect, self._bundle.coverage_mask)
            p.restore()

        # 3. Live Doppler radar frame
        frame_ts = "Offline / No Coverage"
        if self._bundle and self._bundle.radar_frames:
            frame_ts, r_img = self._bundle.radar_frames[self._frame_idx]
            p.save()
            p.setOpacity(self._radar_opacity)
            p.drawImage(view_rect, r_img)
            p.restore()

        # 4. Simulated Cold-As-Ice Emitter bias plume (drifted downwind)
        if self._show_plume:
            intensity = max(0.08, min(0.75, (self._cloud_pct / 130.0) + max(0.0, -self._cold_bias_c) * 0.015))
            dw = math.radians((self._wind_dir_deg + 180.0) % 360.0)
            px = cx + math.sin(dw) * radius * 0.16
            py = cy - math.cos(dw) * radius * 0.16
            grad = QRadialGradient(px, py, radius * (0.45 + 0.35 * intensity))
            grad.setColorAt(0.0, QColor(140, 236, 255, int(105 * intensity)))
            grad.setColorAt(0.45, QColor(42, 155, 240, int(70 * intensity)))
            grad.setColorAt(1.0, QColor(12, 60, 130, 0))
            p.setBrush(QBrush(grad))
            p.setPen(Qt.PenStyle.NoPen)
            p.drawEllipse(QPointF(px, py), radius * 0.80, radius * 0.80)

        # 5. Advected wind streak particles
        u_ms, v_ms = AtmosphericPhysics.wind_uv_from_met(self._wind_spd_kmh, self._wind_dir_deg)
        p.setPen(QPen(QColor(175, 240, 255, 115), 1.2))
        for nx, ny in self._particles:
            sx, sy = cx + nx * radius, cy + ny * radius
            p.drawLine(QPointF(sx, sy), QPointF(sx - u_ms * 0.8, sy + v_ms * 0.8))

        # 6. Rotating PPI Doppler sweep
        if self._show_ppi:
            sw = math.radians(self._sweep_deg)
            path = QPainterPath()
            path.moveTo(cx, cy)
            path.arcTo(view_rect, 90.0 - self._sweep_deg, 28.0)
            path.closeSubpath()
            sg = QRadialGradient(cx, cy, radius)
            sg.setColorAt(0.0, QColor(54, 242, 198, 90))
            sg.setColorAt(0.85, QColor(54, 214, 245, 42))
            sg.setColorAt(1.0, QColor(54, 214, 245, 8))
            p.fillPath(path, QBrush(sg))
            p.setPen(QPen(QColor(110, 255, 224, 200), 1.6))
            p.drawLine(QPointF(cx, cy), QPointF(cx + math.sin(sw) * radius, cy - math.cos(sw) * radius))

        # 7. Range rings & azimuth axes
        ring_pen = QPen(QColor(110, 200, 235, 100), 1.0, Qt.PenStyle.DashLine)
        p.setBrush(Qt.BrushStyle.NoBrush)
        for frac, lbl in ((0.33, "100 km"), (0.66, "200 km"), (0.99, "300 km")):
            p.setPen(ring_pen)
            p.drawEllipse(QPointF(cx, cy), radius * frac, radius * frac)
            p.setPen(QColor(150, 220, 245, 170))
            p.setFont(QFont("Consolas", 8))
            p.drawText(QPointF(cx + 5, cy - radius * frac + 12), lbl)

        p.setPen(ring_pen)
        for deg in (0, 45, 90, 135):
            rr = math.radians(deg)
            p.drawLine(
                QPointF(cx - math.sin(rr) * radius, cy + math.cos(rr) * radius),
                QPointF(cx + math.sin(rr) * radius, cy - math.cos(rr) * radius),
            )

        # 8. Wind vector indicator
        wr = math.radians(self._wind_dir_deg)
        wlen = min(radius * 0.42, max(24.0, self._wind_spd_kmh * 1.4))
        wx, wy = cx + math.sin(wr) * wlen, cy - math.cos(wr) * wlen
        p.setPen(QPen(QColor("#ffbe4f"), 2.2))
        p.drawLine(QPointF(cx, cy), QPointF(wx, wy))
        p.setBrush(QColor("#ffbe4f"))
        p.drawEllipse(QPointF(wx, wy), 3.5, 3.5)

        # 9. Skyfield satellite markers
        if self._show_sats:
            for sat in self._sat_snaps:
                r_frac = (90.0 - max(0.0, sat.alt_deg)) / 90.0
                sr = math.radians(sat.az_deg)
                sx = cx + math.sin(sr) * radius * r_frac * 0.92
                sy = cy - math.cos(sr) * radius * r_frac * 0.92
                col = QColor("#45ff9e") if sat.alt_deg >= 0.0 else QColor("#ff7b7b")
                p.setPen(QPen(col, 1.4))
                p.setBrush(col)
                p.drawEllipse(QPointF(sx, sy), 4.5, 4.5)
                p.setFont(QFont("Consolas", 8, QFont.Weight.Bold))
                p.drawText(QPointF(sx + 7, sy - 3), f"{sat.name[:8]} {sat.alt_deg:+.0f}°")
                p.setFont(QFont("Consolas", 7))
                p.drawText(QPointF(sx + 7, sy + 7), f"Δf {sat.doppler_khz:+.2f}kHz")

        p.setPen(QPen(QColor("#5ee2ff"), 2.0))
        p.setBrush(QColor("#0a141d"))
        p.drawEllipse(QPointF(cx, cy), 5.0, 5.0)
        p.restore()

        p.setPen(QPen(QColor("#2c5a78"), 2.4))
        p.setBrush(Qt.BrushStyle.NoBrush)
        p.drawEllipse(view_rect)

        p.setPen(QColor("#80dcff"))
        p.setFont(QFont("Consolas", 10, QFont.Weight.Bold))
        p.drawText(QPointF(cx - 5, oy + 14), "N")
        p.drawText(QPointF(cx - 5, oy + side - 5), "S")
        p.drawText(QPointF(ox + 6, cy + 4), "W")
        p.drawText(QPointF(ox + side - 16, cy + 4), "E")

        p.setFont(QFont("Consolas", 9, QFont.Weight.Bold))
        p.setPen(QColor("#a6ecff"))
        p.drawText(10, 18, f"DOPPLER SKYVIEW · {self._node_label}")
        p.setFont(QFont("Consolas", 8))
        p.setPen(QColor("#8db8cf"))
        p.drawText(10, 32, f"Frame: {frame_ts} | WC: {self._wc_c:.1f}°C | Wind: {self._wind_spd_kmh:.0f} km/h @ {self._wind_dir_deg:.0f}°")

        leg_x, leg_y, leg_w, leg_h = 12, h - 30, 160, 10
        gl = QLinearGradient(leg_x, leg_y, leg_x + leg_w, leg_y)
        gl.addColorStop(0.0, QColor("#2b6cb0"))
        gl.addColorStop(0.35, QColor("#4fd1c5"))
        gl.addColorStop(0.65, QColor("#f6e05e"))
        gl.addColorStop(0.85, QColor("#ed8936"))
        gl.addColorStop(1.0, QColor("#f56565"))
        p.fillRect(QRectF(leg_x, leg_y, leg_w, leg_h), gl)
        p.setPen(QColor("#9fc5dc"))
        p.setFont(QFont("Consolas", 7))
        p.drawText(leg_x, leg_y + 22, "10 dBZ       Snow/Mod      60+ dBZ")
        p.setPen(QColor("#6b879d"))
        p.drawText(w - 300, h - 8, "Radar: RainViewer | Weather: Open-Meteo | Map: NASA/OSM")


class SynopticWeatherRenderer(QWidget):
    """
    2D Mesoscale Synoptic Weather Graphic Overview Renderer.
    Visualizes an Eulerian 64x64 grid driven by live Open-Meteo observations:
      - Thermal field heatmap (ambient/wind-chill gradient + emitter cold pool)
      - Marching-Squares sea-level pressure isobars (2 hPa spacing)
      - Dynamical cold/warm frontal boundaries derived from thermal gradient
      - Animated RK2-integrated geostrophic wind streamlines
      - Live AI Synoptic Assessment & Risk Banner embedded directly on canvas
    """

    def __init__(self, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.setMinimumSize(640, 480)
        self._nx, self._ny = 56, 40
        self._xs = np.linspace(-400.0, 400.0, self._nx)
        self._ys = np.linspace(-300.0, 300.0, self._ny)
        self._xg, self._yg = np.meshgrid(self._xs, self._ys)

        self._packet: Optional[TelemetryPacket] = None
        self._ai: Optional[AIAdviceBundle] = None
        self._cold_bias_c = -6.0
        self._phase = 0.0
        self._thermal_img: Optional[QImage] = None
        self._isobars: list[tuple[float, list[tuple[float, float, float, float]]]] = []
        self._u_grid = np.zeros((self._ny, self._nx), dtype=np.float64)
        self._v_grid = np.zeros((self._ny, self._nx), dtype=np.float64)
        self._p_low_xy = (-120.0, -75.0)
        self._p_high_xy = (160.0, 85.0)

        rng = np.random.default_rng(7)
        self._seeds = np.column_stack(
            [rng.uniform(-380, 380, 140), rng.uniform(-280, 280, 140)]
        )
        self._timer = QTimer(self)
        self._timer.timeout.connect(self._animate)
        self._timer.start(85)

    def update_state(self, packet: TelemetryPacket, ai: AIAdviceBundle, cold_bias_c: float) -> None:
        self._packet = packet
        self._ai = ai
        self._cold_bias_c = cold_bias_c
        self._recompute_fields()
        self.update()

    def _animate(self) -> None:
        self._phase = (self._phase + 0.025) % (2.0 * math.pi)
        if self._packet is not None:
            # Advect Lagrangian tracer seeds with 2nd-order Runge-Kutta (RK2)
            dt = 0.9
            u1, v1 = self._sample_uv(self._seeds[:, 0], self._seeds[:, 1])
            mx = self._seeds[:, 0] + 0.5 * dt * u1
            my = self._seeds[:, 1] + 0.5 * dt * v1
            u2, v2 = self._sample_uv(mx, my)
            self._seeds[:, 0] += dt * u2
            self._seeds[:, 1] += dt * v2

            oob = (np.abs(self._seeds[:, 0]) > 395.0) | (np.abs(self._seeds[:, 1]) > 295.0)
            if np.any(oob):
                rng = np.random.default_rng()
                k = int(np.sum(oob))
                self._seeds[oob, 0] = rng.uniform(-380.0, 380.0, k)
                self._seeds[oob, 1] = rng.uniform(-280.0, 280.0, k)
        self.update()

    def _sample_uv(self, px: np.ndarray, py: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        ix = np.clip(((px + 400.0) / 800.0 * (self._nx - 1)).astype(int), 0, self._nx - 1)
        iy = np.clip(((py + 300.0) / 600.0 * (self._ny - 1)).astype(int), 0, self._ny - 1)
        return self._u_grid[iy, ix], self._v_grid[iy, ix]

    def _recompute_fields(self) -> None:
        pk = self._packet
        if pk is None:
            return
        xg, yg = self._xg, self._yg
        u0, v0 = AtmosphericPhysics.wind_uv_from_met(pk.wind_speed_kmh, pk.wind_dir_deg)
        # Orient baroclinic low/high dipole perpendicular to synoptic flow
        mag = max(1.0, math.hypot(u0, v0))
        nx_perp, ny_perp = -v0 / mag, u0 / mag
        low_x = nx_perp * 155.0 + 30.0 * math.cos(self._phase)
        low_y = ny_perp * 110.0 + 20.0 * math.sin(self._phase)
        high_x, high_y = -nx_perp * 175.0, -ny_perp * 115.0
        self._p_low_xy = (low_x, low_y)
        self._p_high_xy = (high_x, high_y)

        # Synthetic synoptic pressure anomaly superposed on observed/biased MSL pressure
        dip_amp = 6.0 + (pk.wind_speed_kmh * 0.14)
        p_field = (
            pk.barometric_pressure_hpa
            - dip_amp * np.exp(-((xg - low_x) ** 2 + (yg - low_y) ** 2) / (2.0 * 175.0**2))
            + (dip_amp * 0.72) * np.exp(-((xg - high_x) ** 2 + (yg - high_y) ** 2) / (2.0 * 210.0**2))
        )

        # Pressure gradient -> geostrophic + slight cross-isobaric friction inflow
        dp_dy, dp_dx = np.gradient(p_field, 600.0 / (self._ny - 1), 800.0 / (self._nx - 1))
        hemi_sign = 1.0 if pk.coriolis_f_s1 >= 0.0 else -1.0
        # Scaled visual velocity (km-units per animation step)
        u_geo = u0 * 1.15 - hemi_sign * dp_dy * 130.0 - dp_dx * 28.0
        v_geo = v0 * 1.15 + hemi_sign * dp_dx * 130.0 - dp_dy * 28.0
        self._u_grid = np.clip(u_geo, -18.0, 18.0)
        self._v_grid = np.clip(v_geo, -18.0, 18.0)

        # Thermal field (meridional polar cooling + localized emitter cryo anomaly)
        t_field = (
            pk.ambient_temp_c
            - hemi_sign * (yg / 300.0) * 9.5
            + (self._cold_bias_c * 0.35) * np.exp(-(xg**2 + yg**2) / (2.0 * 125.0**2))
            + 3.0 * np.exp(-((xg - high_x) ** 2 + (yg - high_y) ** 2) / (2.0 * 180.0**2))
        )

        # Map temperature field [-55 C, +15 C] to crisp scientific blue-cyan-amber RGBA image
        norm = np.clip((t_field + 52.0) / 68.0, 0.0, 1.0)
        rgba = np.zeros((self._ny, self._nx, 4), dtype=np.uint8)
        # Piecewise RGB ramp (deep indigo -> icy cyan -> slate teal -> warm amber)
        r = np.interp(norm, [0.0, 0.35, 0.65, 1.0], [18, 22, 65, 225])
        g = np.interp(norm, [0.0, 0.35, 0.65, 1.0], [32, 92, 168, 150])
        b = np.interp(norm, [0.0, 0.35, 0.65, 1.0], [88, 178, 195, 78])
        rgba[:, :, 0] = b.astype(np.uint8)
        rgba[:, :, 1] = g.astype(np.uint8)
        rgba[:, :, 2] = r.astype(np.uint8)
        rgba[:, :, 3] = 225
        # Flip vertically so positive y (North) is top of screen
        rgba_flipped = np.ascontiguousarray(rgba[::-1, :, :])
        qimg = QImage(
            rgba_flipped.data, self._nx, self._ny, self._nx * 4, QImage.Format.Format_ARGB32
        )
        self._thermal_img = qimg.copy()

        # Marching-Squares isobars spaced every 2 hPa
        p_min = math.floor(float(np.min(p_field)) / 2.0) * 2
        p_max = math.ceil(float(np.max(p_field)) / 2.0) * 2
        levels = [float(lv) for lv in range(p_min, p_max + 2, 2)]
        self._isobars = marching_squares_isolines(p_field, levels, self._xs, self._ys)

    def _to_screen(self, x_km: float, y_km: float, plot_rect: QRectF) -> QPointF:
        sx = plot_rect.left() + ((x_km + 400.0) / 800.0) * plot_rect.width()
        sy = plot_rect.bottom() - ((y_km + 300.0) / 600.0) * plot_rect.height()
        return QPointF(sx, sy)

    def _draw_front_line(
        self, p: QPainter, pts: list[QPointF], color: QColor, cold: bool
    ) -> None:
        if len(pts) < 2:
            return
        path = QPainterPath()
        path.moveTo(pts[0])
        for pt in pts[1:]:
            path.lineTo(pt)
        p.setPen(QPen(color, 2.4))
        p.setBrush(Qt.BrushStyle.NoBrush)
        p.drawPath(path)

        p.setBrush(color)
        for i in range(len(pts) - 1):
            a, b = pts[i], pts[i + 1]
            dx, dy = b.x() - a.x(), b.y() - a.y()
            seg_len = math.hypot(dx, dy)
            if seg_len < 12.0:
                continue
            tx, ty = dx / seg_len, dy / seg_len
            nx, ny = -ty, tx
            mid = QPointF((a.x() + b.x()) * 0.5, (a.y() + b.y()) * 0.5)
            if cold:
                tri = QPolygonF(
                    [
                        QPointF(mid.x() - tx * 6, mid.y() - ty * 6),
                        QPointF(mid.x() + tx * 6, mid.y() + ty * 6),
                        QPointF(mid.x() + nx * 11, mid.y() + ny * 11),
                    ]
                )
                p.drawPolygon(tri)
            else:
                p.drawEllipse(QPointF(mid.x() - nx * 5, mid.y() - ny * 5), 5.0, 5.0)

    def paintEvent(self, _event) -> None:
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing, True)
        p.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform, True)

        w, h = self.width(), self.height()
        p.fillRect(self.rect(), QColor("#080d13"))
        header_h = 46
        footer_h = 68
        plot_rect = QRectF(52, header_h, max(100, w - 76), max(100, h - header_h - footer_h))

        # 1. Thermal heatmap image
        if self._thermal_img is not None:
            p.drawImage(plot_rect, self._thermal_img)

        # 2. Lat/Lon km grid
        p.setClipRect(plot_rect)
        p.setPen(QPen(QColor(220, 240, 255, 38), 1.0, Qt.PenStyle.DotLine))
        for gx in range(-300, 400, 100):
            pa = self._to_screen(gx, -300, plot_rect)
            pb = self._to_screen(gx, 300, plot_rect)
            p.drawLine(pa, pb)
        for gy in range(-200, 300, 100):
            pa = self._to_screen(-400, gy, plot_rect)
            pb = self._to_screen(400, gy, plot_rect)
            p.drawLine(pa, pb)

        # 3. Animated RK2 wind streamline streaks
        p.setPen(QPen(QColor(215, 248, 255, 130), 1.25))
        u_arr, v_arr = self._sample_uv(self._seeds[:, 0], self._seeds[:, 1])
        for idx in range(len(self._seeds)):
            sx, sy = self._seeds[idx]
            p1 = self._to_screen(sx, sy, plot_rect)
            p2 = self._to_screen(sx - u_arr[idx] * 2.2, sy - v_arr[idx] * 2.2, plot_rect)
            p.drawLine(p1, p2)

        # 4. Marching-Squares Isobars
        label_count = 0
        for lv, segs in self._isobars:
            is_major = (int(round(lv)) % 4 == 0)
            p.setPen(QPen(QColor(235, 248, 255, 195 if is_major else 110), 1.6 if is_major else 1.0))
            for x1, y1, x2, y2 in segs:
                p.drawLine(self._to_screen(x1, y1, plot_rect), self._to_screen(x2, y2, plot_rect))
            if is_major and segs and label_count < 10:
                lx, ly, _, _ = segs[len(segs) // 2]
                lp = self._to_screen(lx, ly, plot_rect)
                p.setFont(QFont("Consolas", 8, QFont.Weight.Bold))
                p.setPen(QColor("#e8f8ff"))
                p.drawText(lp, f"{int(round(lv))}")
                label_count += 1

        # 5. Cold & Warm Frontal Boundaries emanating from Low center
        lx, ly = self._p_low_xy
        cold_pts = [
            self._to_screen(lx - i * 48.0, ly - i * 32.0 + 18.0 * math.sin(i * 0.7), plot_rect)
            for i in range(6)
        ]
        warm_pts = [
            self._to_screen(lx + i * 45.0, ly + i * 12.0 - 15.0 * math.sin(i * 0.6), plot_rect)
            for i in range(5)
        ]
        self._draw_front_line(p, cold_pts, QColor("#3fb8ff"), cold=True)
        self._draw_front_line(p, warm_pts, QColor("#ff5c74"), cold=False)

        # 6. High / Low synoptic centers & station marker
        lp_scr = self._to_screen(lx, ly, plot_rect)
        hp_scr = self._to_screen(*self._p_high_xy, plot_rect)
        p.setFont(QFont("Segoe UI", 16, QFont.Weight.Bold))
        p.setPen(QColor("#ff6b81"))
        p.drawText(QPointF(lp_scr.x() - 7, lp_scr.y() + 7), "L")
        p.setPen(QColor("#62e0ff"))
        p.drawText(QPointF(hp_scr.x() - 8, hp_scr.y() + 7), "H")

        ctr = self._to_screen(0.0, 0.0, plot_rect)
        p.setPen(QPen(QColor("#ffffff"), 2.0))
        p.setBrush(QColor("#112131"))
        p.drawEllipse(ctr, 6.0, 6.0)
        if self._packet is not None:
            p.setFont(QFont("Consolas", 8, QFont.Weight.Bold))
            p.setPen(QColor("#ffffff"))
            p.drawText(
                QPointF(ctr.x() + 9, ctr.y() - 5),
                f"{self._packet.node_location[:16]} · {self._packet.ambient_temp_c:.1f}°C",
            )
            p.drawText(
                QPointF(ctr.x() + 9, ctr.y() + 8),
                f"MSL {self._packet.barometric_pressure_hpa:.1f} hPa · θe {self._packet.theta_e_k:.0f} K",
            )
        p.setClipping(False)

        # Frame & axis ticks
        p.setPen(QPen(QColor("#2c4a64"), 1.5))
        p.setBrush(Qt.BrushStyle.NoBrush)
        p.drawRect(plot_rect)
        p.setFont(QFont("Consolas", 8))
        p.setPen(QColor("#8cb3ce"))
        for gx in (-300, -150, 0, 150, 300):
            pt = self._to_screen(gx, -300, plot_rect)
            p.drawText(QPointF(pt.x() - 18, plot_rect.bottom() + 14), f"{gx:+d} km")
        for gy in (-200, 0, 200):
            pt = self._to_screen(-400, gy, plot_rect)
            p.drawText(QPointF(6, pt.y() + 4), f"{gy:+d}")

        # Title Header
        p.setFont(QFont("Segoe UI", 11, QFont.Weight.Bold))
        p.setPen(QColor("#92e6ff"))
        p.drawText(52, 22, "MESOSCALE SYNOPTIC WEATHER SYSTEM OVERVIEW (THERMAL · ISOBARS · FRONTS · RK2 FLOW)")
        p.setFont(QFont("Consolas", 8))
        p.setPen(QColor("#7ea5bf"))
        p.drawText(
            52,
            37,
            "Parameterized dipole anchored to live Open-Meteo MSL pressure, wind vector & temperature | Cryo bias kernel active",
        )

        # Embedded AI Synoptic Briefing Banner (bottom)
        banner_rect = QRectF(52, h - footer_h + 18, max(200, w - 76), 44)
        p.fillRect(banner_rect, QColor("#0d1a26"))
        risk = self._ai.risk_level if self._ai else "LOW"
        rc = QColor(RISK_COLORS.get(risk, "#5ee2ff"))
        p.setPen(QPen(rc, 1.4))
        p.drawRoundedRect(banner_rect, 4, 4)

        badge_rect = QRectF(banner_rect.left() + 8, banner_rect.top() + 8, 92, 28)
        p.fillRect(badge_rect, rc)
        p.setPen(QColor("#071017"))
        p.setFont(QFont("Consolas", 9, QFont.Weight.Bold))
        p.drawText(badge_rect, Qt.AlignmentFlag.AlignCenter, f"RISK: {risk}")

        if self._ai is not None:
            p.setPen(QColor("#e4f5ff"))
            p.setFont(QFont("Segoe UI", 9, QFont.Weight.Bold))
            p.drawText(
                int(badge_rect.right() + 12),
                int(banner_rect.top() + 18),
                f"[{self._ai.mode_badge} · {self._ai.trend}]  {self._ai.summary}",
            )
            p.setPen(QColor("#9bc2d9"))
            p.setFont(QFont("Segoe UI", 8))
            p.drawText(
                int(badge_rect.right() + 12),
                int(banner_rect.top() + 34),
                f"Synoptic: {self._ai.synoptic_analysis}  →  Action: {self._ai.recommended_action}",
            )


class AtmosphericSoundingCanvas(QWidget):
    """Vertical Thermodynamic Profile (1000-200 hPa) & Wind-Shear Overview Graphic."""

    def __init__(self, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.setMinimumSize(620, 440)
        self._profile: Optional[VerticalProfile] = None
        self._node_label = "ARCTIC_INUVIK_POLAR"

    def set_profile(self, node_label: str, profile: VerticalProfile) -> None:
        self._node_label = node_label
        self._profile = profile
        self.update()

    def paintEvent(self, _event) -> None:
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing, True)
        w, h = self.width(), self.height()
        p.fillRect(self.rect(), QColor("#080d13"))
        if self._profile is None:
            p.setPen(QColor("#8cb3ce"))
            p.drawText(self.rect(), Qt.AlignmentFlag.AlignCenter, "Awaiting atmospheric sounding profile...")
            return

        prof = self._profile
        p_top, p_bot = 200.0, 1020.0
        t_min, t_max = -80.0, 20.0
        log_top, log_bot = math.log(p_top), math.log(p_bot)

        left_rect = QRectF(62, 46, (w - 130) * 0.68, h - 88)
        right_rect = QRectF(left_rect.right() + 32, 46, (w - 130) * 0.32, h - 88)

        def y_for_p(p_hpa: float) -> float:
            frac = (math.log(max(p_top, min(p_bot, p_hpa))) - log_top) / (log_bot - log_top)
            return left_rect.top() + frac * left_rect.height()

        def x_for_t(t_c: float) -> float:
            return left_rect.left() + ((t_c - t_min) / (t_max - t_min)) * left_rect.width()

        # Header
        p.setFont(QFont("Segoe UI", 11, QFont.Weight.Bold))
        p.setPen(QColor("#8be3ff"))
        p.drawText(62, 22, f"VERTICAL ATMOSPHERIC SOUNDING & WIND-SHEAR OVERVIEW · {self._node_label}")
        p.setFont(QFont("Consolas", 8))
        p.setPen(QColor("#88b0c9"))
        p.drawText(
            62,
            37,
            f"LCL: {prof.lcl_altitude_km:.2f} km ({prof.lcl_pressure_hpa:.0f} hPa, {prof.lcl_temp_c:.1f}°C)  |  "
            f"Cloud Decks L/M/H: {prof.low_cloud_pct:.0f}% / {prof.mid_cloud_pct:.0f}% / {prof.high_cloud_pct:.0f}%",
        )

        # Cloud-deck horizontal bands (Open-Meteo low/mid/high layers)
        decks = [
            (1000.0, 790.0, prof.low_cloud_pct, "LOW DECK"),
            (790.0, 470.0, prof.mid_cloud_pct, "MID DECK"),
            (470.0, 210.0, prof.high_cloud_pct, "HIGH DECK"),
        ]
        for p1, p2, pct, lbl in decks:
            if pct > 5.0:
                y1, y2 = y_for_p(p2), y_for_p(p1)
                alpha = int(min(72, pct * 0.72))
                p.fillRect(QRectF(left_rect.left(), y1, left_rect.width(), y2 - y1), QColor(145, 195, 225, alpha))
                p.setPen(QColor(190, 225, 245, 150))
                p.setFont(QFont("Consolas", 7))
                p.drawText(QPointF(left_rect.left() + 6, y1 + 12), f"{lbl} ({pct:.0f}%)")

        # Horizontal isobars & isotherms
        for p_lbl in (1000, 850, 700, 500, 400, 300, 250, 200):
            yy = y_for_p(p_lbl)
            p.setPen(QPen(QColor(95, 140, 175, 70), 1.0, Qt.PenStyle.DashLine))
            p.drawLine(QPointF(left_rect.left(), yy), QPointF(left_rect.right(), yy))
            p.drawLine(QPointF(right_rect.left(), yy), QPointF(right_rect.right(), yy))
            p.setPen(QColor("#8cb3ce"))
            p.setFont(QFont("Consolas", 8))
            p.drawText(QPointF(8, yy + 4), f"{p_lbl:4d} hPa")

        for t_lbl in range(-70, 21, 10):
            xx = x_for_t(t_lbl)
            is_zero = (t_lbl == 0)
            p.setPen(QPen(QColor("#5ee2ff") if is_zero else QColor(95, 140, 175, 55), 1.4 if is_zero else 1.0, Qt.PenStyle.DashLine))
            p.drawLine(QPointF(xx, left_rect.top()), QPointF(xx, left_rect.bottom()))
            p.setPen(QColor("#67e8ff") if is_zero else QColor("#8cb3ce"))
            p.drawText(QPointF(xx - 10, left_rect.bottom() + 15), f"{t_lbl}°")

        # Shaded moisture band between T(p) and Td(p)
        band_path = QPainterPath()
        pts_t = [QPointF(x_for_t(float(prof.temp_c[i])), y_for_p(float(prof.pressure_hpa[i]))) for i in range(len(prof.pressure_hpa))]
        pts_td = [QPointF(x_for_t(float(prof.dew_point_c[i])), y_for_p(float(prof.pressure_hpa[i]))) for i in range(len(prof.pressure_hpa))]
        band_path.moveTo(pts_t[0])
        for pt in pts_t[1:]:
            band_path.lineTo(pt)
        for pt in reversed(pts_td):
            band_path.lineTo(pt)
        band_path.closeSubpath()
        p.fillPath(band_path, QColor(45, 195, 220, 42))

        # Temperature (T) and Dew Point (Td) curves
        p.setPen(QPen(QColor("#ff6b6b"), 2.4))
        for i in range(len(pts_t) - 1):
            p.drawLine(pts_t[i], pts_t[i + 1])
        p.setPen(QPen(QColor("#38e8c6"), 2.2))
        for i in range(len(pts_td) - 1):
            p.drawLine(pts_td[i], pts_td[i + 1])

        # LCL horizontal marker
        y_lcl = y_for_p(prof.lcl_pressure_hpa)
        p.setPen(QPen(QColor("#ffd166"), 1.6, Qt.PenStyle.DashDotLine))
        p.drawLine(QPointF(left_rect.left(), y_lcl), QPointF(left_rect.right(), y_lcl))
        p.setPen(QColor("#ffd166"))
        p.setFont(QFont("Consolas", 8, QFont.Weight.Bold))
        p.drawText(QPointF(left_rect.right() - 105, y_lcl - 4), f"LCL {prof.lcl_altitude_km:.1f} km")

        # Freezing level marker (if above freezing at surface)
        if prof.freezing_alt_km is not None:
            idx_f = int(np.argmin(np.abs(prof.altitude_km - prof.freezing_alt_km)))
            yf = y_for_p(float(prof.pressure_hpa[idx_f]))
            p.setPen(QPen(QColor("#5ee2ff"), 1.4, Qt.PenStyle.DotLine))
            p.drawLine(QPointF(left_rect.left(), yf), QPointF(left_rect.right(), yf))
            p.drawText(QPointF(left_rect.left() + 8, yf - 4), f"0°C Level ~{prof.freezing_alt_km:.1f} km")

        # Right Panel: Vertical Wind Speed Shear Profile (0 - 150 km/h)
        w_max = max(120.0, float(np.max(prof.wind_speed_kmh)) + 15.0)
        pts_w = [
            QPointF(
                right_rect.left() + (float(prof.wind_speed_kmh[i]) / w_max) * right_rect.width(),
                y_for_p(float(prof.pressure_hpa[i])),
            )
            for i in range(len(prof.pressure_hpa))
        ]
        p.setPen(QPen(QColor("#ffbe4f"), 2.2))
        for i in range(len(pts_w) - 1):
            p.drawLine(pts_w[i], pts_w[i + 1])

        # Wind vector arrows at every other level
        for i in range(0, len(prof.pressure_hpa), 2):
            pt = pts_w[i]
            ang = math.radians(float(prof.wind_dir_deg[i]) + 180.0)
            p.setPen(QPen(QColor("#ffde9c"), 1.5))
            p.drawLine(pt, QPointF(pt.x() + math.sin(ang) * 14.0, pt.y() - math.cos(ang) * 14.0))
            p.setBrush(QColor("#ffbe4f"))
            p.drawEllipse(pt, 3.0, 3.0)

        p.setPen(QColor("#8cb3ce"))
        p.setFont(QFont("Consolas", 8))
        p.drawText(QPointF(right_rect.left(), right_rect.bottom() + 15), "0 km/h")
        p.drawText(QPointF(right_rect.right() - 48, right_rect.bottom() + 15), f"{w_max:.0f} km/h")
        p.drawText(QPointF(left_rect.left() + 6, left_rect.bottom() + 31), "■ Red: Temp T(p)   ■ Teal: Dew Point Td(p)   ■ Yellow: LCL   ■ Amber: Wind Shear")

        # Borders
        p.setPen(QPen(QColor("#2c4a64"), 1.5))
        p.setBrush(Qt.BrushStyle.NoBrush)
        p.drawRect(left_rect)
        p.drawRect(right_rect)


# ==============================================================================
# 6. DIALOGS & UI HELPERS
# ==============================================================================

class TleLoaderDialog(QDialog):
    def __init__(self, current_tles: list[tuple[str, str, str]], parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.setWindowTitle("Load Custom 3-Line TLEs")
        self.resize(620, 320)
        layout = QVBoxLayout(self)
        layout.addWidget(QLabel("Paste 3-line TLE sets (Name / Line 1 / Line 2):"))
        self.editor = QPlainTextEdit()
        self.editor.setPlainText("\n".join(f"{n}\n{l1}\n{l2}" for n, l1, l2 in current_tles))
        layout.addWidget(self.editor)
        btns = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        btns.accepted.connect(self.accept)
        btns.rejected.connect(self.reject)
        layout.addWidget(btns)

    def parsed_triplets(self) -> list[tuple[str, str, str]]:
        lines = [ln.strip() for ln in self.editor.toPlainText().splitlines() if ln.strip()]
        triplets: list[tuple[str, str, str]] = []
        i = 0
        while i + 2 < len(lines):
            if lines[i + 1].startswith("1 ") and lines[i + 2].startswith("2 "):
                triplets.append((lines[i], lines[i + 1], lines[i + 2]))
                i += 3
            else:
                i += 1
        return triplets


class CustomNodeDialog(QDialog):
    def __init__(self, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent)
        self.setWindowTitle("Add Custom Global Locality")
        form = QFormLayout(self)
        self.name_edit = QLineEdit("CUSTOM_LOCALITY")
        self.lat_spin = QDoubleSpinBox()
        self.lat_spin.setRange(-85.0, 85.0)
        self.lat_spin.setDecimals(4)
        self.lat_spin.setValue(49.2827)
        self.lon_spin = QDoubleSpinBox()
        self.lon_spin.setRange(-180.0, 180.0)
        self.lon_spin.setDecimals(4)
        self.lon_spin.setValue(-123.1207)
        form.addRow("Locality Name:", self.name_edit)
        form.addRow("Latitude (-85..85):", self.lat_spin)
        form.addRow("Longitude (-180..180):", self.lon_spin)
        btns = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        btns.accepted.connect(self.accept)
        btns.rejected.connect(self.reject)
        form.addRow(btns)


def make_kpi_card(title: str, value: str = "--", sub: str = "") -> tuple[QFrame, QLabel, QLabel]:
    card = QFrame()
    card.setObjectName("KpiCard")
    vl = QVBoxLayout(card)
    vl.setContentsMargins(8, 5, 8, 5)
    vl.setSpacing(1)
    lt = QLabel(title)
    lt.setStyleSheet("color:#7da6c7; font-size:9px; font-weight:700;")
    lv = QLabel(value)
    lv.setStyleSheet("color:#e9f7ff; font-size:14px; font-weight:700; font-family:Consolas;")
    ls = QLabel(sub)
    ls.setStyleSheet("color:#6f93ad; font-size:9px;")
    vl.addWidget(lt)
    vl.addWidget(lv)
    vl.addWidget(ls)
    return card, lv, ls


def make_dial_card(
    title: str, min_v: int, max_v: int, init_v: int, scale: float, unit: str, on_change: Callable[[], None]
) -> tuple[QFrame, QDial, QLabel]:
    card = QFrame()
    card.setObjectName("DialCard")
    vl = QVBoxLayout(card)
    vl.setContentsMargins(4, 4, 4, 4)
    vl.setSpacing(2)
    lt = QLabel(title)
    lt.setAlignment(Qt.AlignmentFlag.AlignCenter)
    lt.setStyleSheet("color:#7ccaf5; font-size:9px; font-weight:600;")
    dial = QDial()
    dial.setRange(min_v, max_v)
    dial.setValue(init_v)
    dial.setNotchesVisible(True)
    dial.setFixedSize(54, 54)
    lv = QLabel(f"{init_v * scale:g} {unit}")
    lv.setAlignment(Qt.AlignmentFlag.AlignCenter)
    lv.setStyleSheet("color:#e3f5ff; font-size:10px; font-family:Consolas;")

    def _changed(val: int) -> None:
        lv.setText(f"{val * scale:.1f} {unit}" if scale < 1 else f"{val * scale:g} {unit}")
        on_change()

    dial.valueChanged.connect(_changed)
    vl.addWidget(lt)
    vl.addWidget(dial, alignment=Qt.AlignmentFlag.AlignCenter)
    vl.addWidget(lv)
    return card, dial, lv


# ==============================================================================
# 7. MAIN WORKBENCH WINDOW
# ==============================================================================

class MainWindow(QMainWindow):
    def __init__(self, args: argparse.Namespace) -> None:
        super().__init__()
        self.setWindowTitle(
            "POLAR-AERO OMEGA v7 — Synoptic Graphics, Doppler SkyView, Sounding & AI Workbench"
        )
        self.resize(1580, 960)

        self._db_path = args.db
        self._current_tles = list(DEFAULT_TLES)
        self._ai_badge = "LOCAL"

        self.persister = PersistenceWorker(args.db, args.log, args.jsonl, args.udp_host, args.udp_port)
        self.ai_worker = AIAnalystWorker(args.model, args.api_key or "")
        self.weather_worker = WeatherFeedWorker()
        self.skyview_worker = DopplerSkyViewWorker()
        self.engine = SimulationEngine(EmitterControls(), self.ai_worker, self.persister)

        self._build_ui()
        self._connect_signals()

        self._radar_play_timer = QTimer(self)
        self._radar_play_timer.timeout.connect(self._step_radar_frame)
        self._wx_refresh_timer = QTimer(self)
        self._wx_refresh_timer.timeout.connect(lambda: self._trigger_live_refresh(force=False))
        self._wx_refresh_timer.start(300_000)

        self.persister.start()
        self.ai_worker.start()
        self.weather_worker.start()
        self.skyview_worker.start()
        self.engine.start()

        self._trigger_live_refresh(force=False)
        self._push_controls()

    def _build_ui(self) -> None:
        central = QWidget()
        self.setCentralWidget(central)
        root = QHBoxLayout(central)
        root.setContentsMargins(6, 6, 6, 6)
        root.setSpacing(6)

        splitter = QSplitter(Qt.Orientation.Horizontal)
        root.addWidget(splitter)

        # Left Dock
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setMinimumWidth(335)
        scroll.setMaximumWidth(395)
        left_panel = QWidget()
        ll = QVBoxLayout(left_panel)
        ll.setContentsMargins(4, 4, 4, 4)
        ll.setSpacing(6)
        scroll.setWidget(left_panel)
        splitter.addWidget(scroll)

        # Card 1: Gemini API Key & Interactions API Controls
        api_box = QGroupBox("Gemini Interactions API (Live Analyst)")
        api_box.setObjectName("ApiBox")
        al = QVBoxLayout(api_box)
        kr = QHBoxLayout()
        self.api_key_edit = QLineEdit()
        self.api_key_edit.setEchoMode(QLineEdit.EchoMode.Password)
        self.api_key_edit.setPlaceholderText("Enter GEMINI_API_KEY (blank = heuristic)")
        self.api_show_btn = QPushButton("Show")
        self.api_show_btn.setCheckable(True)
        self.api_show_btn.setFixedWidth(48)
        kr.addWidget(self.api_key_edit)
        kr.addWidget(self.api_show_btn)
        al.addLayout(kr)

        mr = QHBoxLayout()
        self.model_combo = QComboBox()
        self.model_combo.setEditable(True)
        self.model_combo.addItems(list(SUPPORTED_GEMINI_MODELS))
        self.api_connect_btn = QPushButton("Verify & Connect")
        self.api_connect_btn.setObjectName("ConnectBtn")
        mr.addWidget(self.model_combo, 1)
        mr.addWidget(self.api_connect_btn)
        al.addLayout(mr)

        self.chk_ai_stateful = QCheckBox("Stateful Context (previous_interaction_id)")
        self.chk_ai_stateful.setChecked(True)
        al.addWidget(self.chk_ai_stateful)
        self.api_status_lbl = QLabel("Mode: LOCAL heuristic (key unset)")
        self.api_status_lbl.setStyleSheet("color:#8ec5e0; font-size:10px;")
        al.addWidget(self.api_status_lbl)
        ll.addWidget(api_box)

        # Card 2: Locality & Feeds
        live_box = QGroupBox("Global Locality & Live Data")
        live_box.setObjectName("LiveBox")
        lvl = QVBoxLayout(live_box)
        nr = QHBoxLayout()
        self.node_combo = QComboBox()
        self.node_combo.addItems(list(GLOBAL_NODES.keys()))
        self.add_node_btn = QPushButton("+Loc")
        self.add_node_btn.setFixedWidth(44)
        nr.addWidget(self.node_combo, 1)
        nr.addWidget(self.add_node_btn)
        lvl.addLayout(nr)

        cr = QHBoxLayout()
        self.chk_live_wx = QCheckBox("Live Open-Meteo")
        self.chk_live_wx.setChecked(True)
        self.chk_auto_cycle = QCheckBox("Auto-Cycle")
        cr.addWidget(self.chk_live_wx)
        cr.addWidget(self.chk_auto_cycle)
        lvl.addLayout(cr)

        fr = QHBoxLayout()
        self.btn_refresh_live = QPushButton("Refresh Live Feeds")
        self.btn_load_tle = QPushButton("TLEs")
        self.btn_load_tle.setFixedWidth(52)
        fr.addWidget(self.btn_refresh_live, 1)
        fr.addWidget(self.btn_load_tle)
        lvl.addLayout(fr)

        sr = QHBoxLayout()
        sr.addWidget(QLabel("Sat:"))
        self.sat_combo = QComboBox()
        self.sat_combo.addItem("AUTO_MAX_EL")
        self.sat_combo.addItems(self.engine.get_satellite_names())
        sr.addWidget(self.sat_combo, 1)
        lvl.addLayout(sr)
        ll.addWidget(live_box)

        # Card 3: Emitter Bias Dials
        db = QGroupBox("Cold-As-Ice Emitter Dials (Simulation Bias)")
        dg = QGridLayout(db)
        dg.setSpacing(4)
        d_defs = [
            ("Cryo Bias", -40, 20, -6, 1.0, "°C"),
            ("Temp Off", -20, 20, 0, 1.0, "°C"),
            ("Sim Wind", 0, 120, 28, 1.0, "km/h"),
            ("Grey Bias", -50, 50, 0, 1.0, "%"),
            ("RH Bias", -40, 40, 0, 1.0, "%"),
            ("Press Δ", -40, 40, 0, 1.0, "hPa"),
            ("Polar Gain", 2, 40, 16, 0.1, "x"),
            ("Harmonic", 2, 45, 12, 1.0, "Hz"),
            ("Gate Freq", 1, 40, 10, 1.0, "Hz"),
        ]
        self.dials: list[QDial] = []
        for idx, (t, lo, hi, init, sc, unit) in enumerate(d_defs):
            card, dial, _ = make_dial_card(t, lo, hi, init, sc, unit, self._push_controls)
            dg.addWidget(card, idx // 3, idx % 3)
            self.dials.append(dial)
        (
            self.dial_cold_bias,
            self.dial_temp_off,
            self.dial_wind,
            self.dial_grey,
            self.dial_moist,
            self.dial_press,
            self.dial_gain,
            self.dial_harm,
            self.dial_gate,
        ) = self.dials
        ll.addWidget(db)

        # Card 4: DSP & Forecast
        dsp_box = QGroupBox("DSP / Duty / Forecast Settings")
        df = QFormLayout(dsp_box)
        self.chk_filter = QCheckBox("SOS Bandpass Enabled")
        self.chk_filter.setChecked(True)
        self.spin_lo = QDoubleSpinBox()
        self.spin_lo.setRange(0.2, 100.0)
        self.spin_lo.setValue(0.8)
        self.spin_hi = QDoubleSpinBox()
        self.spin_hi.setRange(2.0, 240.0)
        self.spin_hi.setValue(48.0)
        pb = QHBoxLayout()
        pb.addWidget(self.spin_lo)
        pb.addWidget(QLabel("–"))
        pb.addWidget(self.spin_hi)
        df.addRow(self.chk_filter)
        df.addRow("Passband (Hz):", pb)
        self.pulse_combo = QComboBox()
        self.pulse_combo.addItems(["AUTO", "IN", "OUT"])
        df.addRow("Pulse Mode:", self.pulse_combo)
        self.chk_manual_duty = QCheckBox("Manual Duty")
        self.spin_duty = QDoubleSpinBox()
        self.spin_duty.setRange(0.05, 0.95)
        self.spin_duty.setSingleStep(0.05)
        self.spin_duty.setValue(0.50)
        df.addRow(self.chk_manual_duty, self.spin_duty)
        self.spin_carrier_off = QDoubleSpinBox()
        self.spin_carrier_off.setRange(-20.0, 20.0)
        df.addRow("Carrier Δ (MHz):", self.spin_carrier_off)
        self.horizon_combo = QComboBox()
        self.horizon_combo.addItems(["24h", "72h", "168h (7d)"])
        self.horizon_combo.setCurrentIndex(1)
        df.addRow("Horizon:", self.horizon_combo)
        self.spin_cadence = QSpinBox()
        self.spin_cadence.setRange(200, 5000)
        self.spin_cadence.setSingleStep(100)
        self.spin_cadence.setValue(1000)
        df.addRow("Cadence (ms):", self.spin_cadence)
        ll.addWidget(dsp_box)

        # Card 5: Session & Persistence
        sb = QGroupBox("Session & Persistence")
        sl = QVBoxLayout(sb)
        self.btn_run = QPushButton("RUNNING (Click to Pause)")
        self.btn_run.setObjectName("MasterRunBtn")
        self.btn_run.setCheckable(True)
        self.btn_run.setChecked(True)
        sl.addWidget(self.btn_run)
        br = QHBoxLayout()
        self.btn_ai_now = QPushButton("Briefing Now")
        self.btn_flush = QPushButton("Flush DB")
        self.btn_csv = QPushButton("Export CSV")
        br.addWidget(self.btn_ai_now)
        br.addWidget(self.btn_flush)
        br.addWidget(self.btn_csv)
        sl.addLayout(br)
        tr = QHBoxLayout()
        self.chk_ai = QCheckBox("AI Eval")
        self.chk_ai.setChecked(True)
        self.chk_udp = QCheckBox("UDP")
        self.chk_udp.setChecked(True)
        self.chk_rec = QCheckBox("SQLite")
        self.chk_rec.setChecked(True)
        tr.addWidget(self.chk_ai)
        tr.addWidget(self.chk_udp)
        tr.addWidget(self.chk_rec)
        sl.addLayout(tr)
        ll.addWidget(sb)
        ll.addStretch(1)

        # Right Workspace
        rp = QWidget()
        rl = QVBoxLayout(rp)
        rl.setContentsMargins(2, 2, 2, 2)
        rl.setSpacing(6)
        splitter.addWidget(rp)
        splitter.setStretchFactor(1, 1)

        # 7 KPI Cards
        kpi_row = QHBoxLayout()
        kpi_row.setSpacing(5)
        self.kpi_labels: list[tuple[QLabel, QLabel]] = []
        for title, val, sub in (
            ("WIND CHILL", "-- °C", "Ambient"),
            ("THERMO / LCL", "-- °C", "θe -- K"),
            ("OPACITY / τ", "-- %", "Tr --"),
            ("DOPPLER / M-P", "-- dBZ", "R -- mm/h"),
            ("ACTIVE SAT", "--", "El --° | Δf --"),
            ("OMEGA / 132", "--", "Duty --"),
            ("AI RISK / FC", "--", "24h / 72h"),
        ):
            frame, lv, ls = make_kpi_card(title, val, sub)
            kpi_row.addWidget(frame, 1)
            self.kpi_labels.append((lv, ls))
        rl.addLayout(kpi_row)

        self.tabs = QTabWidget()
        rl.addWidget(self.tabs, 1)

        self._build_skyview_tab()
        self._build_synoptic_tab()
        self._build_sounding_tab()
        self._build_dsp_tab()
        self._build_orbit_tab()
        self._build_forecast_tab()
        self._build_pass_table_tab()
        self._build_ai_diagnostics_tab()

        self.statusBar().showMessage("Booting live Open-Meteo, RainViewer, Skyfield & Graphic Renderers...")

    def _build_skyview_tab(self) -> None:
        tab = QWidget()
        hl = QHBoxLayout(tab)
        col = QVBoxLayout()
        self.skyview_canvas = SkyViewCanvas()
        col.addWidget(self.skyview_canvas, 1)

        bar = QHBoxLayout()
        self.basemap_combo = QComboBox()
        self.basemap_combo.addItem("NASA GIBS Blue Marble", "NASA_GIBS")
        self.basemap_combo.addItem("OpenStreetMap (Dark)", "OSM_DARK")
        self.basemap_combo.addItem("Grid Only (Offline)", "GRID")
        self.zoom_spin = QSpinBox()
        self.zoom_spin.setRange(2, RAINVIEWER_MAX_ZOOM)
        self.zoom_spin.setValue(5)
        self.zoom_spin.setPrefix("z")
        self.frames_spin = QSpinBox()
        self.frames_spin.setRange(1, 12)
        self.frames_spin.setValue(6)
        self.frames_spin.setSuffix(" fr")
        self.btn_radar_play = QPushButton("Play Loop")
        self.btn_radar_play.setCheckable(True)
        self.btn_radar_step = QPushButton("Next")
        self.opacity_slider = QSlider(Qt.Orientation.Horizontal)
        self.opacity_slider.setRange(0, 100)
        self.opacity_slider.setValue(80)
        self.opacity_slider.setFixedWidth(80)
        self.btn_save_sky = QPushButton("Save PNG")

        for w in (
            self.basemap_combo,
            self.zoom_spin,
            self.frames_spin,
            self.btn_radar_play,
            self.btn_radar_step,
            QLabel("α:"),
            self.opacity_slider,
            self.btn_save_sky,
        ):
            bar.addWidget(w)
        col.addLayout(bar)

        ov = QHBoxLayout()
        self.chk_ppi = QCheckBox("PPI Sweep")
        self.chk_ppi.setChecked(True)
        self.chk_plume = QCheckBox("Emitter Plume")
        self.chk_plume.setChecked(True)
        self.chk_sats_ov = QCheckBox("Satellites")
        self.chk_sats_ov.setChecked(True)
        self.chk_cov = QCheckBox("Coverage Mask")
        self.chk_cov.setChecked(True)
        self.skyview_status_lbl = QLabel("Awaiting frames...")
        self.skyview_status_lbl.setStyleSheet("color:#7fc7e8;")
        for w in (self.chk_ppi, self.chk_plume, self.chk_sats_ov, self.chk_cov):
            ov.addWidget(w)
        ov.addStretch(1)
        ov.addWidget(self.skyview_status_lbl)
        col.addLayout(ov)
        hl.addLayout(col, 3)

        side = QGroupBox("Live Surface & Layer Feed (Open-Meteo)")
        side.setMinimumWidth(260)
        side.setMaximumWidth(320)
        sl = QVBoxLayout(side)
        self.wx_summary_lbl = QLabel("Fetching live weather...")
        self.wx_summary_lbl.setWordWrap(True)
        self.wx_summary_lbl.setStyleSheet("font-family:Consolas; font-size:10px; color:#d8f2ff;")
        sl.addWidget(self.wx_summary_lbl)
        self.wx_table = QTableWidget(13, 2)
        self.wx_table.setHorizontalHeaderLabels(["Metric", "Value"])
        self.wx_table.verticalHeader().setVisible(False)
        self.wx_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.wx_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        sl.addWidget(self.wx_table, 1)
        attr = QLabel("Radar: RainViewer · Weather: Open-Meteo (CC BY 4.0)\nBasemap: NASA GIBS / © OpenStreetMap contributors")
        attr.setStyleSheet("color:#6c8ca3; font-size:9px;")
        sl.addWidget(attr)
        hl.addWidget(side, 1)
        self.tabs.addTab(tab, "Doppler SkyView")

    def _build_synoptic_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.synoptic_canvas = SynopticWeatherRenderer()
        vl.addWidget(self.synoptic_canvas, 1)
        bar = QHBoxLayout()
        bar.addWidget(
            QLabel("Mesoscale Eulerian rendering: Marching-Squares 2 hPa isobars, thermal gradient, fronts, RK2 flow & live AI banner")
        )
        bar.addStretch(1)
        self.btn_save_synoptic = QPushButton("Save Synoptic PNG")
        bar.addWidget(self.btn_save_synoptic)
        vl.addLayout(bar)
        self.tabs.addTab(tab, "Synoptic Graphic")

    def _build_sounding_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.sounding_canvas = AtmosphericSoundingCanvas()
        vl.addWidget(self.sounding_canvas, 1)
        bar = QHBoxLayout()
        bar.addWidget(QLabel("Hydrostatic profile (1000–200 hPa) fusing surface T/Td/P + Open-Meteo low/mid/high cloud decks & 100 m wind shear"))
        bar.addStretch(1)
        self.btn_save_sounding = QPushButton("Save Sounding PNG")
        bar.addWidget(self.btn_save_sounding)
        vl.addLayout(bar)
        self.tabs.addTab(tab, "Vertical Sounding")

    def _build_dsp_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        sp = QSplitter(Qt.Orientation.Horizontal)
        self.osc_plot = pg.PlotWidget(title="Oscilloscope (Ch 0–2 & Emitter Gate)")
        self.osc_plot.showGrid(x=True, y=True, alpha=0.25)
        self.osc_curves = [
            self.osc_plot.plot(pen=pg.mkPen("#36d6f5", width=1.4)),
            self.osc_plot.plot(pen=pg.mkPen("#45ff9e", width=1.1)),
            self.osc_plot.plot(pen=pg.mkPen("#ffbe4f", width=1.1)),
        ]
        self.gate_curve = self.osc_plot.plot(pen=pg.mkPen("#ff6d94", width=1.0, style=Qt.PenStyle.DashLine))
        sp.addWidget(self.osc_plot)

        self.psd_plot = pg.PlotWidget(title="Hann-Windowed Welch PSD (Ch 0)")
        self.psd_plot.showGrid(x=True, y=True, alpha=0.25)
        self.psd_curve = self.psd_plot.plot(pen=pg.mkPen("#62d8ff", width=1.6))
        sp.addWidget(self.psd_plot)
        vl.addWidget(sp, 1)

        self.rms_plot = pg.PlotWidget(title="21-Channel RMS Matrix (mV)")
        self.rms_bars = pg.BarGraphItem(x=np.arange(N_CHANNELS), height=np.zeros(N_CHANNELS), width=0.65, brush="#2a8ab8")
        self.rms_plot.addItem(self.rms_bars)
        vl.addWidget(self.rms_plot, 1)
        self.tabs.addTab(tab, "Telemetry & DSP")

    def _build_orbit_tab(self) -> None:
        tab = QWidget()
        hl = QHBoxLayout(tab)
        self.radar_plot = pg.PlotWidget(title="Topocentric Sky Radar (Az / El)")
        self.radar_plot.setAspectLocked(True)
        self.radar_plot.setXRange(-96, 96)
        self.radar_plot.setYRange(-96, 96)
        self.radar_plot.hideAxis("bottom")
        self.radar_plot.hideAxis("left")
        th = np.linspace(0, 2 * np.pi, 180)
        for rv in (30, 60, 90):
            self.radar_plot.plot(rv * np.cos(th), rv * np.sin(th), pen=pg.mkPen("#24445c", style=Qt.PenStyle.DashLine))
        self.radar_sat_scatter = pg.ScatterPlotItem(size=12, pen=pg.mkPen("#e6fbff", width=1.2))
        self.radar_plot.addItem(self.radar_sat_scatter)
        self.radar_sat_labels: list[pg.TextItem] = []
        hl.addWidget(self.radar_plot, 1)

        self.map_plot = pg.PlotWidget(title="WGS84 Ground Track (Antimeridian-Split)")
        self.map_plot.setXRange(-180, 180)
        self.map_plot.setYRange(-90, 90)
        self.map_plot.showGrid(x=True, y=True, alpha=0.25)
        for rlat in (66.56, 0.0, -66.56):
            self.map_plot.plot([-180, 180], [rlat, rlat], pen=pg.mkPen("#2c6b8c", style=Qt.PenStyle.DotLine))
        self.map_nodes_scatter = pg.ScatterPlotItem(
            x=[v[1] for v in GLOBAL_NODES.values()],
            y=[v[0] for v in GLOBAL_NODES.values()],
            size=8,
            brush="#ffbe4f",
            symbol="t",
        )
        self.map_plot.addItem(self.map_nodes_scatter)
        self.map_track_curves: dict[str, pg.PlotDataItem] = {}
        self.map_sat_scatter = pg.ScatterPlotItem(size=11, brush="#45ff9e")
        self.map_plot.addItem(self.map_sat_scatter)
        hl.addWidget(self.map_plot, 2)
        self.tabs.addTab(tab, "Orbit & Ground Track")

    def _build_forecast_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.fc_wc_plot = pg.PlotWidget(title="Multi-Horizon Wind-Chill Projection (+ Live Open-Meteo Overlay)")
        self.fc_wc_plot.showGrid(x=True, y=True, alpha=0.25)
        self.fc_low_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#2c6282", width=1.0, style=Qt.PenStyle.DotLine))
        self.fc_high_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#2c6282", width=1.0, style=Qt.PenStyle.DotLine))
        self.fc_wc_plot.addItem(pg.FillBetweenItem(self.fc_low_curve, self.fc_high_curve, brush=QColor(54, 180, 235, 38)))
        self.fc_med_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#5ee2ff", width=2.2))
        self.fc_live_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#45ff9e", width=2.0, style=Qt.PenStyle.DashLine))
        vl.addWidget(self.fc_wc_plot, 2)

        sp = QSplitter(Qt.Orientation.Horizontal)
        self.fc_grey_plot = pg.PlotWidget(title="Sky Grey Opacity Projection (%)")
        self.fc_grey_curve = self.fc_grey_plot.plot(pen=pg.mkPen("#a4b8c8", width=1.8))
        sp.addWidget(self.fc_grey_plot)
        self.fc_om_plot = pg.PlotWidget(title="Omega Complexity Projection")
        self.fc_om_curve = self.fc_om_plot.plot(pen=pg.mkPen("#ffbe4f", width=1.8))
        sp.addWidget(self.fc_om_plot)
        vl.addWidget(sp, 1)
        self.tabs.addTab(tab, "Forecast")

    def _build_pass_table_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.pass_table = QTableWidget(0, 8)
        self.pass_table.setHorizontalHeaderLabels(
            ["Satellite", "Sub-Lat", "Sub-Lon", "El (°)", "Az (°)", "Range (km)", "Doppler (kHz)", "FSPL (dB)"]
        )
        self.pass_table.verticalHeader().setVisible(False)
        self.pass_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.pass_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        vl.addWidget(self.pass_table, 1)
        self.tabs.addTab(tab, "Pass Table")

    def _build_ai_diagnostics_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.ai_card_lbl = QPlainTextEdit()
        self.ai_card_lbl.setReadOnly(True)
        self.ai_card_lbl.setMaximumHeight(115)
        self.ai_card_lbl.setStyleSheet("border:1px solid #285f7e; background:#0d1a26; color:#dff6ff; font-size:11px;")
        vl.addWidget(QLabel("Latest AI Synoptic Briefing:"))
        vl.addWidget(self.ai_card_lbl)
        vl.addWidget(QLabel("Event & Network Diagnostics Log:"))
        self.log_view = QPlainTextEdit()
        self.log_view.setReadOnly(True)
        self.log_view.setMaximumBlockCount(400)
        vl.addWidget(self.log_view, 1)
        vl.addWidget(QLabel("Latest TelemetryPacket (JSON):"))
        self.json_preview = QPlainTextEdit()
        self.json_preview.setReadOnly(True)
        self.json_preview.setMaximumHeight(175)
        vl.addWidget(self.json_preview)
        self.tabs.addTab(tab, "AI Briefings & Log")

    def _connect_signals(self) -> None:
        self.api_show_btn.toggled.connect(
            lambda c: self.api_key_edit.setEchoMode(QLineEdit.EchoMode.Normal if c else QLineEdit.EchoMode.Password)
        )
        self.api_connect_btn.clicked.connect(self._on_connect_api)
        self.node_combo.currentTextChanged.connect(self._on_node_changed)
        self.add_node_btn.clicked.connect(self._on_add_custom_node)
        self.btn_refresh_live.clicked.connect(lambda: self._trigger_live_refresh(force=True))
        self.btn_load_tle.clicked.connect(self._on_load_tles)
        self.sat_combo.currentTextChanged.connect(self._push_controls)

        self.basemap_combo.currentIndexChanged.connect(lambda: self._trigger_skyview_refresh(force=False))
        self.zoom_spin.valueChanged.connect(lambda: self._trigger_skyview_refresh(force=False))
        self.frames_spin.valueChanged.connect(lambda: self._trigger_skyview_refresh(force=False))
        self.btn_radar_play.toggled.connect(self._on_toggle_radar_loop)
        self.btn_radar_step.clicked.connect(self._step_radar_frame)
        self.opacity_slider.valueChanged.connect(lambda v: self.skyview_canvas.set_radar_opacity(v / 100.0))
        self.btn_save_sky.clicked.connect(lambda: self._save_widget_png(self.skyview_canvas, "skyview_v7.png"))
        self.btn_save_synoptic.clicked.connect(lambda: self._save_widget_png(self.synoptic_canvas, "synoptic_v7.png"))
        self.btn_save_sounding.clicked.connect(lambda: self._save_widget_png(self.sounding_canvas, "sounding_v7.png"))

        for chk in (self.chk_ppi, self.chk_plume, self.chk_sats_ov, self.chk_cov):
            chk.toggled.connect(
                lambda: self.skyview_canvas.set_overlays(
                    self.chk_ppi.isChecked(),
                    self.chk_plume.isChecked(),
                    self.chk_sats_ov.isChecked(),
                    self.chk_cov.isChecked(),
                )
            )

        for w in (
            self.chk_live_wx,
            self.chk_auto_cycle,
            self.chk_filter,
            self.chk_manual_duty,
            self.chk_ai,
            self.chk_ai_stateful,
            self.chk_udp,
            self.chk_rec,
        ):
            w.toggled.connect(self._push_controls)
        for w in (self.spin_lo, self.spin_hi, self.spin_duty, self.spin_carrier_off, self.spin_cadence):
            w.valueChanged.connect(self._push_controls)
        for w in (self.pulse_combo, self.horizon_combo):
            w.currentIndexChanged.connect(self._push_controls)

        self.btn_run.toggled.connect(self._on_toggle_run)
        self.btn_ai_now.clicked.connect(self.engine.trigger_ai_now)
        self.btn_flush.clicked.connect(self.persister.request_flush)
        self.btn_csv.clicked.connect(self._on_export_csv)

        self.engine.cycle_ready.connect(self._on_cycle_ready)
        self.engine.log_event.connect(self._append_log)
        self.ai_worker.advice_ready.connect(self._on_ai_advice)
        self.ai_worker.auth_status.connect(self._on_auth_status)
        self.persister.status_msg.connect(lambda m: self.statusBar().showMessage(m, 4000))
        self.weather_worker.weather_ready.connect(self._on_weather_ready)
        self.weather_worker.status_msg.connect(self._append_log)
        self.skyview_worker.skyview_ready.connect(self._on_skyview_ready)
        self.skyview_worker.status_msg.connect(self._append_log)

    def _current_controls(self) -> EmitterControls:
        h_map = {0: 24, 1: 72, 2: 168}
        return EmitterControls(
            node_name=self.node_combo.currentText(),
            satellite_mode=self.sat_combo.currentText(),
            auto_cycle_nodes=self.chk_auto_cycle.isChecked(),
            use_live_weather=self.chk_live_wx.isChecked(),
            pulse_mode=self.pulse_combo.currentText(),
            filter_enabled=self.chk_filter.isChecked(),
            filter_low_hz=float(self.spin_lo.value()),
            filter_high_hz=float(self.spin_hi.value()),
            temp_offset_c=float(self.dial_temp_off.value()),
            cold_emitter_bias_c=float(self.dial_cold_bias.value()),
            wind_speed_kmh=float(self.dial_wind.value()),
            grey_opacity_bias_pct=float(self.dial_grey.value()),
            moisture_bias_pct=float(self.dial_moist.value()),
            pressure_anomaly_hpa=float(self.dial_press.value()),
            carrier_offset_mhz=float(self.spin_carrier_off.value()),
            manual_duty_override=self.chk_manual_duty.isChecked(),
            manual_duty_ratio=float(self.spin_duty.value()),
            polar_gain=float(self.dial_gain.value()) * 0.1,
            harmonic_freq_hz=float(self.dial_harm.value()),
            gate_freq_hz=float(self.dial_gate.value()),
            cadence_ms=int(self.spin_cadence.value()),
            forecast_horizon_h=h_map.get(self.horizon_combo.currentIndex(), 72),
            ai_enabled=self.chk_ai.isChecked(),
            ai_stateful=self.chk_ai_stateful.isChecked(),
            udp_enabled=self.chk_udp.isChecked(),
            recording_enabled=self.chk_rec.isChecked(),
        )

    def _push_controls(self) -> None:
        self.engine.update_controls(self._current_controls())

    def _trigger_live_refresh(self, force: bool = False) -> None:
        node = self.node_combo.currentText()
        lat, lon = GLOBAL_NODES.get(node, (68.3607, -133.5238))
        self.weather_worker.request_node(node, lat, lon, force=force)
        self._trigger_skyview_refresh(force=force)

    def _trigger_skyview_refresh(self, force: bool = False) -> None:
        node = self.node_combo.currentText()
        lat, lon = GLOBAL_NODES.get(node, (68.3607, -133.5238))
        self.skyview_worker.request_view(
            node, lat, lon, self.zoom_spin.value(), str(self.basemap_combo.currentData()), self.frames_spin.value(), force
        )

    def _on_node_changed(self, _name: str) -> None:
        self.ai_worker.reset_context()
        self._push_controls()
        self._trigger_live_refresh(force=False)

    def _on_add_custom_node(self) -> None:
        dlg = CustomNodeDialog(self)
        if dlg.exec() == QDialog.DialogCode.Accepted:
            raw = dlg.name_edit.text().strip().upper().replace(" ", "_") or "CUSTOM_LOC"
            lat, lon = dlg.lat_spin.value(), dlg.lon_spin.value()
            self.engine.register_custom_node(raw, lat, lon)
            if self.node_combo.findText(raw) < 0:
                self.node_combo.addItem(raw)
            self.node_combo.setCurrentText(raw)
            self.map_nodes_scatter.setData(
                x=[v[1] for v in GLOBAL_NODES.values()], y=[v[0] for v in GLOBAL_NODES.values()]
            )
            self._append_log(f"Registered custom locality {raw} ({lat:.4f}, {lon:.4f})")

    def _on_connect_api(self) -> None:
        self.api_status_lbl.setText("Verifying key & model via Interactions API...")
        self.ai_worker.configure_client_async(self.api_key_edit.text(), self.model_combo.currentText(), verify=True)

    def _on_load_tles(self) -> None:
        dlg = TleLoaderDialog(self._current_tles, self)
        if dlg.exec() == QDialog.DialogCode.Accepted:
            parsed = dlg.parsed_triplets()
            if not parsed:
                QMessageBox.warning(self, "Invalid TLEs", "No valid 3-line TLE sets found.")
                return
            self._current_tles = parsed
            names = self.engine.replace_satellites(parsed)
            self.sat_combo.blockSignals(True)
            self.sat_combo.clear()
            self.sat_combo.addItem("AUTO_MAX_EL")
            self.sat_combo.addItems(names)
            self.sat_combo.blockSignals(False)
            self._push_controls()

    def _on_toggle_run(self, checked: bool) -> None:
        self.engine.set_paused(not checked)
        self.btn_run.setText("RUNNING (Click to Pause)" if checked else "PAUSED (Click to Resume)")

    def _on_toggle_radar_loop(self, playing: bool) -> None:
        if playing:
            self._radar_play_timer.start(650)
            self.btn_radar_play.setText("Pause")
        else:
            self._radar_play_timer.stop()
            self.btn_radar_play.setText("Play Loop")

    def _step_radar_frame(self) -> None:
        self.skyview_canvas.set_frame_index(self.skyview_canvas._frame_idx + 1)
        ts_str, dbz = self.skyview_canvas.current_frame_info()
        self.engine.set_radar_meta(ts_str, dbz)

    def _save_widget_png(self, widget: QWidget, default_name: str) -> None:
        path, _ = QFileDialog.getSaveFileName(self, "Save Graphic PNG", default_name, "PNG Files (*.png)")
        if path and widget.grab().save(path, "PNG"):
            self._append_log(f"Exported graphic PNG → {path}")

    def _on_export_csv(self) -> None:
        self.persister.request_flush()
        out_path, _ = QFileDialog.getSaveFileName(self, "Export CSV", "polar_omega_v7_export.csv", "CSV Files (*.csv)")
        if not out_path:
            return
        try:
            conn = sqlite3.connect(self._db_path)
            rows = conn.execute(f"SELECT {', '.join(PACKET_FIELDS)} FROM polar_telemetry_stream ORDER BY id ASC").fetchall()
            conn.close()
            with Path(out_path).open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(PACKET_FIELDS)
                writer.writerows(rows)
            self._append_log(f"Exported {len(rows)} rows → {out_path}")
        except Exception as exc:
            QMessageBox.warning(self, "Export Failed", str(exc))

    @pyqtSlot(bool, str)
    def _on_auth_status(self, ok: bool, msg: str) -> None:
        self.api_status_lbl.setStyleSheet(f"color:{'#45ff9e' if ok else '#ffad60'}; font-size:10px;")
        self.api_status_lbl.setText(msg)
        self._append_log(f"[AI Auth] {msg}")

    @pyqtSlot(object)
    def _on_ai_advice(self, bundle: AIAdviceBundle) -> None:
        self._ai_badge = bundle.mode_badge
        self.engine.set_ai_advice(bundle)
        self.ai_card_lbl.setPlainText(
            f"[{bundle.mode_badge}] RISK={bundle.risk_level} | TREND={bundle.trend} | "
            f"24h ΔWC={bundle.wc_delta_24h_c:+.2f}°C | Duty Shift={bundle.duty_shift:+.4f}\n"
            f"Summary:  {bundle.summary}\n"
            f"Synoptic: {bundle.synoptic_analysis}\n"
            f"Action:   {bundle.recommended_action}"
            + (f"\nInteraction ID: {bundle.interaction_id}" if bundle.interaction_id else "")
        )
        self._append_log(f"[{bundle.mode_badge}] {bundle.risk_level}/{bundle.trend} | {bundle.summary}")

    @pyqtSlot(object)
    def _on_weather_ready(self, obs: LiveWeatherObs) -> None:
        self.engine.set_live_weather(obs)
        cond = WMO_CODES.get(obs.weather_code, f"WMO {obs.weather_code}")
        self.wx_summary_lbl.setText(f"{obs.node_name}\n({obs.lat:.3f}, {obs.lon:.3f})\n{cond} · {obs.fetched_utc}")
        rows = [
            ("Temp (2m)", f"{obs.temp_c:.1f} °C"),
            ("Apparent", f"{obs.apparent_c:.1f} °C"),
            ("Dew Point", f"{obs.dew_point_c:.1f} °C"),
            ("Rel. Humidity", f"{obs.rh_pct:.0f} %"),
            ("Pressure MSL", f"{obs.pressure_msl_hpa:.1f} hPa"),
            ("Surface Press", f"{obs.surface_pressure_hpa:.1f} hPa"),
            ("Cloud L/M/H", f"{obs.cloud_low_pct:.0f}/{obs.cloud_mid_pct:.0f}/{obs.cloud_high_pct:.0f}%"),
            ("Wind 10m", f"{obs.wind_speed_kmh:.1f} km/h @ {obs.wind_dir_deg:.0f}°"),
            ("Wind 100m", f"{obs.wind_speed_100m_kmh:.1f} km/h @ {obs.wind_dir_100m_deg:.0f}°"),
            ("Gusts 10m", f"{obs.wind_gusts_kmh:.1f} km/h"),
            ("Precip / Rain", f"{obs.precip_mm:.2f} / {obs.rain_mm:.2f} mm"),
            ("Snowfall", f"{obs.snowfall_cm:.2f} cm"),
            ("Shortwave Rad", f"{obs.shortwave_wm2:.0f} W/m²"),
        ]
        for r, (k, v) in enumerate(rows):
            self.wx_table.setItem(r, 0, QTableWidgetItem(k))
            self.wx_table.setItem(r, 1, QTableWidgetItem(v))

    @pyqtSlot(object)
    def _on_skyview_ready(self, bundle: SkyViewBundle) -> None:
        self.skyview_canvas.set_bundle(bundle)
        self.skyview_status_lbl.setText(bundle.status_text)
        ts_str, dbz = self.skyview_canvas.current_frame_info()
        self.engine.set_radar_meta(ts_str, dbz)

    @pyqtSlot(str)
    def _append_log(self, msg: str) -> None:
        self.log_view.appendPlainText(f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}Z] {msg}")

    @pyqtSlot(object)
    def _on_cycle_ready(self, bundle: CycleBundle) -> None:
        pk = bundle.packet
        # KPI Cards
        self.kpi_labels[0][0].setText(f"{pk.arctic_wind_chill_c:.1f} °C")
        self.kpi_labels[0][1].setText(f"Amb {pk.ambient_temp_c:.1f}°C | {pk.data_source_mode}")
        self.kpi_labels[1][0].setText(f"LCL {pk.lcl_altitude_m:.0f} m")
        self.kpi_labels[1][1].setText(f"Td {pk.dew_point_c:.1f}°C | θe {pk.theta_e_k:.0f}K | ρ {pk.air_density_kg_m3:.2f}")
        self.kpi_labels[2][0].setText(f"{pk.sky_grey_opacity_pct:.1f} %")
        self.kpi_labels[2][1].setText(f"τ {pk.cloud_optical_depth:.2f} | Tr {pk.solar_transmittance:.2f}")
        self.kpi_labels[3][0].setText(f"{pk.radar_dbz_est:.1f} dBZ")
        self.kpi_labels[3][1].setText(f"R {pk.rain_rate_mm_h:.2f} mm/h | {pk.radar_frame_utc}")
        self.kpi_labels[4][0].setText(pk.satellite_identifier[:13])
        self.kpi_labels[4][1].setText(f"El {pk.topocentric_elevation:+.1f}° | Δf {pk.doppler_shift_khz:+.2f} kHz")
        self.kpi_labels[5][0].setText(f"Ω {pk.omega_acid_complexity:.1f}")
        self.kpi_labels[5][1].setText(f"132={pk.algo_132_em_yy_4dd:.1f} | D={pk.transistor_duty_ratio:.3f}")
        rc = RISK_COLORS.get(pk.ai_risk_level, "#5ee2ff")
        self.kpi_labels[6][0].setStyleSheet(f"color:{rc}; font-size:14px; font-weight:700; font-family:Consolas;")
        self.kpi_labels[6][0].setText(f"{pk.ai_risk_level} · {pk.ai_trend}")
        self.kpi_labels[6][1].setText(f"{pk.forecast_24h_wc_c:.1f} / {pk.forecast_72h_wc_c:.1f}°C | {self._ai_badge}")

        # Update custom scientific rendering canvases
        self.skyview_canvas.update_live_telemetry(
            pk.node_location,
            pk.arctic_wind_chill_c,
            pk.wind_dir_deg,
            pk.wind_speed_kmh,
            pk.sky_grey_opacity_pct,
            float(self.dial_cold_bias.value()),
            bundle.sat_snapshots,
        )
        self.synoptic_canvas.update_state(pk, bundle.ai_advice, float(self.dial_cold_bias.value()))
        self.sounding_canvas.set_profile(pk.node_location, bundle.vertical_profile)

        # DSP plots
        for i in range(3):
            self.osc_curves[i].setData(bundle.t_axis, bundle.ch_preview[i])
        self.gate_curve.setData(bundle.t_axis, (bundle.gate_wave - 0.5) * 1.5)
        self.psd_curve.setData(bundle.freqs, bundle.psd_db)
        self.rms_bars.setOpts(height=bundle.ch_rms)

        # Sky Radar + WGS84 Ground Track
        spots = []
        for lbl in self.radar_sat_labels:
            self.radar_plot.removeItem(lbl)
        self.radar_sat_labels.clear()
        s_lons, s_lats = [], []
        palette = ["#45ff9e", "#62d8ff", "#ffbe4f", "#ff77a9", "#b794f4"]
        for idx, sat in enumerate(bundle.sat_snapshots):
            rp = 90.0 - max(0.0, sat.alt_deg)
            ar = math.radians(sat.az_deg)
            rx, ry = rp * math.sin(ar), rp * math.cos(ar)
            col = palette[idx % len(palette)] if sat.alt_deg >= 0.0 else "#f56565"
            spots.append({"pos": (rx, ry), "brush": col})
            ti = pg.TextItem(f"{sat.name[:8]} ({sat.alt_deg:+.0f}°)", color=col, anchor=(0, 1))
            ti.setPos(rx + 2, ry + 2)
            self.radar_plot.addItem(ti)
            self.radar_sat_labels.append(ti)
            s_lons.append(sat.sub_lon)
            s_lats.append(sat.sub_lat)
            if sat.name not in self.map_track_curves:
                self.map_track_curves[sat.name] = self.map_plot.plot(pen=pg.mkPen(palette[idx % len(palette)], width=1.4))
            self.map_track_curves[sat.name].setData(sat.track_lons, sat.track_lats, connect="finite")
        self.radar_sat_scatter.setData(spots)
        self.map_sat_scatter.setData(x=s_lons, y=s_lats)

        # Forecast plots
        fc = bundle.forecast
        self.fc_low_curve.setData(fc.hours, fc.wc_low)
        self.fc_high_curve.setData(fc.hours, fc.wc_high)
        self.fc_med_curve.setData(fc.hours, fc.wc_median)
        if fc.live_hours.size > 0:
            self.fc_live_curve.setData(fc.live_hours, fc.live_wc)
        else:
            self.fc_live_curve.clear()
        self.fc_grey_curve.setData(fc.hours, fc.grey_proj)
        self.fc_om_curve.setData(fc.hours, fc.omega_proj)

        # Pass Table
        self.pass_table.setRowCount(len(bundle.sat_snapshots))
        for r, sat in enumerate(bundle.sat_snapshots):
            for c, val in enumerate(
                (
                    sat.name,
                    f"{sat.sub_lat:.3f}",
                    f"{sat.sub_lon:.3f}",
                    f"{sat.alt_deg:+.2f}",
                    f"{sat.az_deg:.1f}",
                    f"{sat.range_km:.1f}",
                    f"{sat.doppler_khz:+.3f}",
                    f"{sat.fspl_db:.2f}",
                )
            ):
                item = QTableWidgetItem(val)
                if c == 3 and sat.alt_deg >= 0.0:
                    item.setForeground(QColor("#45ff9e"))
                self.pass_table.setItem(r, c, item)

        self.json_preview.setPlainText(json.dumps({f: getattr(pk, f) for f in PACKET_FIELDS}, indent=2))

    def closeEvent(self, event) -> None:
        self._radar_play_timer.stop()
        self._wx_refresh_timer.stop()
        self.engine.stop()
        self.weather_worker.stop()
        self.skyview_worker.stop()
        self.ai_worker.stop()
        self.persister.stop()
        super().closeEvent(event)


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="POLAR-AERO OMEGA v7 Atmospheric Graphics & AI Workbench")
    ap.add_argument("--db", default=DEFAULT_DB_PATH)
    ap.add_argument("--log", default=DEFAULT_LOG_PATH)
    ap.add_argument("--jsonl", default=DEFAULT_JSONL_PATH)
    ap.add_argument("--udp-host", default=DEFAULT_UDP_HOST)
    ap.add_argument("--udp-port", type=int, default=DEFAULT_UDP_PORT)
    ap.add_argument("--model", default=DEFAULT_GEMINI_MODEL)
    ap.add_argument("--api-key", default="")
    return ap.parse_args()


def main() -> int:
    pg.setConfigOptions(antialias=True, background="#0b1118", foreground="#b8cde0")
    app = QApplication(sys.argv)
    app.setStyleSheet(DARK_QSS)
    win = MainWindow(parse_args())
    win.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())

