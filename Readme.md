# POLAR-AERO OMEGA v7

**Atmospheric Graphics, Doppler SkyView, Vertical Sounding & AI-Synthesized Telemetry Workbench**

[English](#english) | [Français](#fran%C3%A7ais) | [Español](#espa%C3%B1ol) | [简体中文](#%E7%AE%80%E4%BD%93%E4%B8%AD%E6%96%87) | [日本語](#%E6%97%A5%E6%9C%AC%E8%AA%9E)

---

<a id="english"></a>

## 🇬🇧 English

### Overview

**POLAR-AERO OMEGA v7** is a multi-threaded PyQt6 scientific workbench that fuses real-time public meteorological feeds, Doppler radar tile pyramids, astrodynamical satellite propagation, stateful digital signal processing (DSP), custom `QPainter` weather graphics, and structured Gemini AI synoptic briefings.

> **Simulation Boundary:** Surface observations, 7-day hourly layers, radar frames, and orbital mechanics are driven by real public APIs and loaded TLEs. The 2D mesoscale dipole/isobars, downwind emitter cold plume, and 21-channel DSP waveform are mathematical visualizations and simulations. This software cannot physically emit energy or alter real-world weather.

### Features

* **Doppler SkyView Dome:** Circular radar overlay aligning RainViewer composite frames onto NASA GIBS Blue Marble (`GoogleMapsCompatible_Level8`) or darkened OpenStreetMap tiles, complete with coverage blind-spot masks, animated wind advection particles, rotating PPI sweep, and live Skyfield satellite markers.
* **Synoptic Graphic Renderer:** 2D Eulerian grid displaying smooth thermal gradients, Marching-Squares sea-level pressure isobars (2 hPa spacing), cold/warm frontal boundaries, animated RK2 wind streamlines, and an embedded AI synoptic risk banner.
* **Vertical Atmospheric Sounding:** Hydrostatic profile (`1000–200 hPa`) showing $T$ and $T_d$ curves, Bolton (1980) LCL, $0^\circ\text{C}$ freezing level, Open-Meteo low/mid/high cloud decks, and vertical wind-shear vectors.
* **Telemetry & DSP Suite:** 21-channel sensor synthesis ($f_s = 500\text{ Hz}$), 4th-order Butterworth SOS bandpass filter, Hann-windowed Welch PSD, and RMS channel matrix.
* **Gemini Interactions API Analyst:** Optional live synoptic briefings using structured JSON schemas and stateful context chaining (`previous_interaction_id`), with automatic offline local heuristic fallback.

### Installation

```bash
pip install numpy scipy skyfield PyQt6 pyqtgraph

# Optional: enable live Gemini AI synoptic briefings
pip install "google-genai>=2.3.0" pydantic
```

### Usage

```bash
python polar_omega_v7.py
```

**Optional CLI Flags:**

* `--db <path>`: Custom SQLite database path (default: `polar_arctic_omega_telemetry_v7.db`)
* `--model <id>`: Gemini model ID (default: `gemini-4-hydrogen`)
* `--api-key <key>`: Gemini API key (can also be entered in the GUI or set via `GEMINI_API_KEY`)
* `--udp-host <ip>` / `--udp-port <port>`: UDP telemetry broadcast target (default: `127.0.0.1:50505`)

### Quick Start Tips

1. **Active Radar Echoes:** Start with `PACIFIC_VANCOUVER_COAST` or `ATLANTIC_REYKJAVIK_FJORD` to view active RainViewer Doppler precipitation echoes alongside the coverage mask (high-Arctic stations fall outside ground radar range).
2. **Gemini API Setup:** Paste your API key in the **Gemini Interactions API** panel on the left dock and click **Verify & Connect**. Leave blank to use the built-in local heuristic model.
3. **Exporting Data & Graphics:** Use **Save PNG** below the SkyView, Synoptic, or Sounding canvases to export high-resolution graphics. Click **Export CSV** in the Session panel to dump the SQLite WAL database.
4. **Custom Localities & TLEs:** Click **+Loc** to add any global lat/lon coordinate, or **TLEs** to paste custom 3-line satellite ephemerides.

---

<a id="français"></a>

## 🇫🇷 Français

### Aperçu

**POLAR-AERO OMEGA v7** est un poste de travail scientifique PyQt6 multithread qui fusionne des flux météorologiques publics en temps réel, des tuiles radar Doppler, la propagation orbitale de satellites, le traitement numérique du signal (DSP), des graphiques météo personnalisés et des analyses synoptiques structurées par IA Gemini.

> **Limites de la simulation :** Les observations de surface, les couches horaires sur 7 jours, les images radar et la mécanique orbitale proviennent de flux publics réels et de TLE chargés. Le dipôle méso-échelle 2D, le panache froid et le signal DSP à 21 canaux sont des simulations numériques. Ce logiciel n'émet aucune énergie physique et ne modifie pas la météo réelle.

### Installation

```bash
pip install numpy scipy skyfield PyQt6 pyqtgraph

# Optionnel : activer les analyses synoptiques Gemini en direct
pip install "google-genai>=2.3.0" pydantic
```

### Utilisation

```bash
python polar_omega_v7.py
```

### Conseils de démarrage rapide

1. **Échos radar actifs :** Sélectionnez `PACIFIC_VANCOUVER_COAST` ou `ATLANTIC_REYKJAVIK_FJORD` pour visualiser les précipitations Doppler RainViewer (les stations polaires sont hors de portée des radars au sol).
2. **Configuration Gemini :** Saisissez votre clé dans le panneau **Gemini Interactions API** et cliquez sur **Verify & Connect**. Sans clé, l'heuristique locale fonctionne automatiquement hors ligne.
3. **Exportation :** Utilisez **Save PNG** sous les graphiques (`SkyView`, `Synoptic`, `Sounding`) ou **Export CSV** pour exporter la base SQLite.
4. **Lieux et satellites :** Cliquez sur **+Loc** pour ajouter des coordonnées personnalisées ou **TLEs** pour charger vos propres orbites.

---

<a id="español"></a>

## 🇪🇸 Español

### Descripción general

**POLAR-AERO OMEGA v7** es una estación de trabajo científica en PyQt6 que combina datos meteorológicos públicos en tiempo real, radar Doppler, propagación orbital de satélites, procesamiento digital de señales (DSP), gráficos atmosféricos personalizados e informes sinópticos estructurados con IA Gemini.

> **Límite de simulación:** Las observaciones de superficie, pronósticos por hora de 7 días, radar y órbitas usan datos públicos reales. El dipolo de mesoescala 2D, la pluma fría del emisor y las ondas DSP de 21 canales son simulaciones matemáticas. El software no emite energía física ni altera el clima real.

### Instalación

```bash
pip install numpy scipy skyfield PyQt6 pyqtgraph

# Opcional: habilitar informes en vivo de Gemini AI
pip install "google-genai>=2.3.0" pydantic
```

### Uso

```bash
python polar_omega_v7.py
```

### Inicio rápido

1. **Ecos de radar activos:** Seleccione `PACIFIC_VANCOUVER_COAST` o `ATLANTIC_REYKJAVIK_FJORD` para ver ecos Doppler reales de RainViewer junto con la máscara de cobertura.
2. **API de Gemini:** Ingrese su clave en el panel **Gemini Interactions API** y presione **Verify & Connect**. Si se deja en blanco, se usará la heurística local sin conexión.
3. **Exportar:** Use **Save PNG** en los paneles gráficos o **Export CSV** para exportar la base de datos SQLite.
4. **Personalización:** Use **+Loc** para agregar nuevas coordenadas globales y **TLEs** para cargar satélites personalizados.

---

<a id="简体中文"></a>

## 简体中文

### 项目简介

**POLAR-AERO OMEGA v7** 是一款基于 PyQt6 的多线程大气科学与遥测可视化工作台，集成了实时公开气象数据、多普勒雷达瓦片、卫星轨道传播、21 通道数字信号处理（DSP）、自定义 `QPainter` 天气绘图以及 Gemini AI 结构化天气简报。

> **模拟边界说明：** 地面观测、7 天逐小时分层数据、雷达图像和轨道力学均来自真实公开 API 及已加载的 TLE；二维中尺度气压偶极子、等压线、下风向冷羽流及 21 通道 DSP 波形均为数学可视化与仿真。本软件不会发射任何物理能量，也不会改变现实天气。

### 安装步骤

```bash
pip install numpy scipy skyfield PyQt6 pyqtgraph

# 可选：启用实时 Gemini AI 天气简报
pip install "google-genai>=2.3.0" pydantic
```

### 启动运行

```bash
python polar_omega_v7.py
```

### 快速上手

1. **查看实时雷达回波：** 建议先选择 `PACIFIC_VANCOUVER_COAST` 或 `ATLANTIC_REYKJAVIK_FJORD` 站点，可同时看到活跃的 RainViewer 降水回波与覆盖盲区掩膜（极地站点通常超出地面雷达探测范围）。
2. **配置 Gemini API：** 在左侧 **Gemini Interactions API** 面板填入密钥并点击 **Verify & Connect**。留空时将自动使用内置的本地启发式模型。
3. **导出图像与数据：** 点击 `SkyView`、`Synoptic`、`Sounding` 画布下方的 **Save PNG** 可导出高清图片；点击 **Export CSV** 可导出 SQLite 数据库记录。
4. **自定义站点与轨道：** 点击 **+Loc** 添加任意经纬度站点，或点击 **TLEs** 导入自定义三行卫星星历。

---

<a id="日本語"></a>

## 🇯🇵 日本語

### 概要

**POLAR-AERO OMEGA v7** は、リアルタイム気象データ、ドップラーレーダータイル、衛星軌道計算、21 チャンネル DSP 信号処理、カスタム `QPainter` 気象グラフィック、および Gemini AI による構造化シノプティック解析を統合したマルチスレッド PyQt6 ワークベンチです。

> **シミュレーション範囲について：** 地上観測、7 日間の時間別データ、レーダー画像、および軌道計算は実際の公開 API と TLE を使用しています。2D メソスケール等圧線、低温プルーム、および 21 チャンネル DSP 波形は数学的シミュレーションであり、物理エネルギーの放射や実際の気象改変は行いません。

### インストール

```bash
pip install numpy scipy skyfield PyQt6 pyqtgraph

# オプション：Gemini AI ライブ解析を有効化
pip install "google-genai>=2.3.0" pydantic
```

### 起動方法

```bash
python polar_omega_v7.py
```

### クイックスタート

1. **レーダーエコーの確認：** 極域観測点は地上レーダー圏外のため、最初は `PACIFIC_VANCOUVER_COAST` または `ATLANTIC_REYKJAVIK_FJORD` を選択すると、RainViewer の降水エコーとカバレッジマスクを確認できます。
2. **Gemini API 設定：** 左パネルの **Gemini Interactions API** にキーを入力し **Verify & Connect** をクリックします。未入力の場合はローカルのヒューリスティック解析が自動動作します。
3. **データ・画像のエクスポート：** 各キャンバスの **Save PNG** で画像保存、**Export CSV** で SQLite データベースの出力が可能です。
4. **カスタム地点・衛星：** **+Loc** で任意の緯度経度を追加でき、**TLEs** から独自の 3 行軌道要素を読み込めます。

---

### Data Sources & Attribution

* **Weather Data:** [Open-Meteo](https://open-meteo.com/) (CC BY 4.0)
* **Doppler Radar:** [RainViewer Weather Maps API](https://www.rainviewer.com/api.html)
* **Basemaps:** NASA GIBS Blue Marble / © OpenStreetMap contributors
