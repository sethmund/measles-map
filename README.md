# 🗺️ North American Measles Tracker (Live)

![Status](https://img.shields.io/badge/Status-Live-green)

<img width="923" height="1274" alt="image" src="https://github.com/user-attachments/assets/d67b5a85-a367-4021-95b4-2dcd145174a7" />


An interactive, drill-down epidemiological map of confirmed measles cases across North America (United States, Canada, and Mexico), built with **D3.js**.

### 🔴 [Click Here to View the Live Map](https://sethmund.github.io/measles-map/)

---

## ℹ️ About
This project visualizes the current North American measles outbreak using a multi-resolution geographic interface.
- **State/Provincial Level:** Displays a unified continental overview mapping Canadian provinces, Mexican states, and US states.
- **County Level (US):** Click-to-zoom functionality on US states reveals granular county-level case data.
- **Automated Data Pipeline:** A GitHub Actions ETL workflow executes daily to scrape, clean, and merge disparate international data sources into a standardized `measles_na_update.csv`.

## 📊 Data Sources
Data is sourced and aggregated dynamically from international health authorities and academic repositories:
- **United States:** [Johns Hopkins University (JHU) CSSE Measles Data Repository](https://github.com/CSSEGISandData/measles_data).
- **Canada:** [Public Health Agency of Canada (PHAC) Health Infobase](https://health-infobase.canada.ca/measles-rubella/).
- **Mexico:** Secretaría de Salud / Dirección General de Epidemiología (DGE) [open data for febrile rash illnesses (EFE)](https://www.gob.mx/salud/documentos/datos-abiertos-bases-historicas-de-enfermedades-febriles-exantematicas?idiom=es). The weekly case-level ZIP is aggregated to laboratory/clinically confirmed measles (`DIAGNOSTICO = 1`) by state of residence, including deaths.

**Date slider:** `measles_timeseries.json` holds cumulative counts at each week's end (Saturday) since Jan 1, plus the latest day. US counts come from the JHU line list by report date. PHAC and the SSA only publish current totals, so `history_na.csv` keeps each day's Canadian and Mexican totals; it was rebuilt from this repo's git history, so Canada and Mexico start on Mar 7, 2026. `scripts/build_timeseries.py` adds today's rows and rebuilds the file daily (`--backfill` rebuilds the history from git). The map can also open at a date with `?date=2026-06-01`, and on the 4-week view with `?window=4w`.

## 🛠️ System Architecture & Tech Stack

**Frontend (Visualization):**
- **D3.js (v7):** For spatial rendering, geometric transitions, and choropleth threshold scaling.
- **TopoJSON:** Custom unified continental topology (`NA.json`) to handle multi-national geometries and eliminate spatial gaps.
- **HTML/CSS:** Interface layout, legend generation, and tooltip styling.

**Backend (ETL Pipeline):**
- **Python 3:** Data extraction, transformation, and loading.
- **Libraries:** `pandas` (data manipulation), `pdfplumber` (resolving weekly ZIP links from the yearly SSA index PDF), `BeautifulSoup` (dynamic URL resolution), `requests`.
- **GitHub Actions:** CI/CD cron job for daily data synchronization and automated repository commits.
