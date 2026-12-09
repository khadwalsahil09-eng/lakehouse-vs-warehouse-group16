# Push this to GitHub (5 minutes, on your Mac)

Repo name suggestion: `lakehouse-vs-warehouse-group16` (public, so the professor can open the link).

```bash
cd ~/Desktop/lakehouse-github-pack   # wherever you put this folder
git init
git add .
git commit -m "Lakehouse vs Warehouse under skewed data — Group 16 (COSC 5606)"
```

Then on github.com: New repository -> same name -> Create (do NOT tick README/.gitignore/license, this folder already has them) -> copy the `git remote add origin ...` + `git push -u origin main` lines it shows and run them.

Paste that repo link into the Dec 11 IEEE report submission (one PDF per group, due Fri Dec 11, 11:59 PM Toronto).

## What's in here / what's not
- In: all 5 top-level Python scripts, `sql/` (Postgres, DuckDB, Spark), `working-model/` (Streamlit demo), `results/*.csv`, README.md, RESULTS_SUMMARY.md.
- NOT in: `data/` (CSV/Parquet/Delta, ~20 MB in the zip) — anyone can regenerate it exactly with `python3 generate_data.py` (seed 42). Also not in: report PDFs, decks, charts, query-plan .txt files — those stay in the submission zip.
