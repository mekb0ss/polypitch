# PolyPitch Cloud (Zero-Cost GitHub Actions + GitHub Pages)

Displays upcoming Polymarket soccer fixtures (This Week & Next Week) filtered strictly by `league_mappings.json`, running completely free with no credit card and no always-on server.

## Files Included
- `discover_games.py` — Connected version of your scanner (reads `league_mappings.json`, keeps legacy CSV export compatibility, and exports `data/fixtures.json` for the web UI).
- `league_mappings.json` — Your 40 active canonical leagues and skip rules.
- `requirements.txt` — Python dependencies (`requests`, `urllib3`, `orjson`).
- `.github/workflows/update_fixtures.yml` — Scheduled job (every 2 hours UTC + manual Run button) that refreshes `data/fixtures.json` and commits changes back to the repo.
- `index.html` — Self-contained dark-obsidian PolyPitch dashboard reading `./data/fixtures.json`.
- `data/fixtures.json` — Seed file overwritten on every sync.

## Quick Setup
1. Create a **public** GitHub repository (required for unlimited free GitHub Actions minutes and free GitHub Pages).
2. Upload/push all files **including the hidden `.github/workflows/update_fixtures.yml` folder** to the `main` branch.
3. Go to **Settings → Actions → General → Workflow permissions** and enable **Read and write permissions**.
4. Go to **Settings → Pages → Build and deployment**, set Source to **Deploy from a branch**, Branch to `main`, Folder to `/ (root)`, and save.
5. Go to **Actions → Update Polymarket Fixtures → Run workflow** to trigger your first live pull.
6. Visit `https://<your-username>.github.io/<repo-name>/` to see live fixtures.

## Local Usage (Unchanged)
Running `python discover_games.py` with no flags keeps your existing desktop defaults (48h horizon, `$5,000` min game liquidity, `6¢` max spread, UTF-8 BOM CSV output).
To build a local 14-day UI JSON feed manually:
```bash
python discover_games.py --horizon-hours 336 --min-game-liquidity 1000 --min-market-liq-24h 50 --min-market-liq-later 50 --max-spread 0.15 --json data/fixtures.json --no-csv
```
