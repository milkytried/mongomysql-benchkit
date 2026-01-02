# MongoDB vs MySQL (IoT time-series) Benchmark Kit

This kit generates a synthetic IoT time-series dataset, loads it into **MongoDB** and **MySQL**, runs a small query suite, and outputs:
- `results/runs.csv` (raw runs)
- `results/summary.csv` (mean results)
- `results/plots/*.png` (graphs)

## 1) Prereqs
- Docker + Docker Compose
- Python 3.10+ (recommended)
- ~5–10GB free disk (depends on dataset size)

## 2) Start databases
```bash
docker compose up -d
```

## 3) Create venv + install deps
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## 4) Run the benchmark
Default runs S/M/L scales with 3 repeats and produces tables + plots.
```bash
python benchmark.py
python plot_results.py results/runs.csv
```

Optional knobs:
```bash
python benchmark.py --scales S M --runs 5 --interval_s 1 --seed 42
```

## 5) Where outputs go
- `results/runs.csv`
- `results/summary.csv`
- `results/plots/`

## 6) What to report in your paper
Record these in your Methodology:
- CPU model, RAM, storage type (SSD/HDD), OS
- MongoDB + MySQL versions (the script logs them in `runs.csv` meta row)
- Dataset scale parameters used (sensors, points per sensor, interval)
- Indexes/primary keys
- Query definitions (Q1–Q4 in `benchmark.py`)
