# report_on_adwoa_claims

Validation of the brief's claims about Adwoa's Pandas promotion report, before
any data profiling or pipeline work. The findings are in
`report_on_adwoa_claims.md`; every figure in it comes from a file in `evidence/`.

- **Cohort:** `cohort_1` (set in `.env`, never committed)
- **Runs dated:** 2026-12-15, Africa/Accra (GMT)
- **Raw exports untouched:** every command only generates data or reads it

## Contents

```
report_on_adwoa_claims/
├── README.md
├── report_on_adwoa_claims.md
└── evidence/
    ├── 01_generate_dev.txt
    ├── 02_generate_history.txt
    ├── 03_baseline_dev_runs.txt
    ├── 04_baseline_history.txt
    ├── 05_baseline_dev_rerun.txt
    ├── 06_baseline_history_rerun.txt
    ├── 06_mem_history.csv
    ├── 07_generate_s005_s010_s020.txt
    ├── 08_baseline_s005.txt
    ├── 08_mem_s005.csv
    ├── 09_generate_s003.txt
    ├── 10_baseline_s003.txt
    └── 10_mem_s003.csv
```

File numbers follow the order the commands were run. The three `.csv` files are
`docker stats` samples (container name, memory used / limit, percent), one row
about every 2–3 s.

## How to reproduce

Bash (Git Bash on Windows), from the lab folder. The generator's output folder
must be empty or not exist; the same cohort and scale always give the same data.

1. Generate the copies (one command per scale). **Expected:** the summary lines in `evidence/01`, `02`, `07` and `09`.
   ```bash
   docker compose exec spark bash -c \
     'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/s003 --scale 0.03'
   ```
2. In a second terminal, sample memory into a new file for each run; stop it with Ctrl+C when the run ends.
   ```bash
   while true; do
     docker stats --no-stream --format "{{.Name}},{{.MemUsage}},{{.MemPerc}}" | grep pandas >> mem_run.csv
   done
   ```
3. Run the script on one copy and record time and exit code. **Expected:** exit `0` for `dev`, `137` from `s003` upwards.
   ```bash
   { time BASELINE_DATASET=s003 docker compose --profile baseline run --rm pandas ; } 2>&1 | tee run.txt
   echo "exit code: ${PIPESTATUS[0]}" | tee -a run.txt
   ```

Do not use `docker compose down -v` once real work exists: it deletes the
`kk-data` and `kk-lake` volumes, i.e. the generated history and the Iceberg warehouse.
