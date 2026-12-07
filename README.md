# JobRadar — Autonomous Job Scrapper

A zero-cloud-dependency, local-first & cloud-ready job intelligence scraper and tracker.

## Features
- **Async Concurrent ATS Scraper (`radar.py`):** Scans Greenhouse, Lever, Ashby, SmartRecruiters, Workday, and generic career sites (Schema.org `JobPosting` JSON-LD, `sitemap.xml`, and HTML link extraction) concurrently with HTTP `ETag` (`304 Not Modified`) caching.
- **Live Aggregator (`python-jobspy`):** Concurrently pulls live openings from Indeed, LinkedIn, and Naukri.
- **Auto-Discovery:** Feed any company name or `https://...` career URL in the dashboard to auto-detect its ATS board.
- **Local Web Dashboard (`app.py`):** Self-contained localhost UI (`http://127.0.0.1:8000`) backed by SQLite (`jobradar.db`) with filtering, status tracking, **Power Scan**, and CSV export (`/api/export.csv`).
- **Optional AI & Push Alerts:** Works out of the box with zero API keys; optionally set `GEMINI_API_KEY` (or `OLLAMA_MODEL`) for AI passability insights and `NTFY_TOPIC` or `TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID` for push alerts.

## Quick Start (Local)
```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
python app.py
```
Open `http://127.0.0.1:8000` in your browser.

## Autonomous Cloud Deployment (GitHub Actions)
1. Push this repository to GitHub (`.github/workflows/radar.yml` is pre-configured).
2. *(Optional)* Add any of `GEMINI_API_KEY`, `NTFY_TOPIC`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` under **Settings → Secrets and variables → Actions**.
3. Enable **Actions** and run **JobRadar Autonomous Scan** manually or let it run hourly on schedule. Each run uploads `jobradar_export.csv` and `jobradar.db` as workflow artifacts.
