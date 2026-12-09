# Lakehouse vs Warehouse - Python working demo (Streamlit)

## What it is
The working model of the COSC-5606 Group 16 project
("Lakehouse Versus Warehouse Under Skewed Data"), rebuilt in
Python with Streamlit because the web version's buttons did not
work. Pick a dataset, a system and a query - it shows the real
median time, the SQL, and a chart comparing all systems.

## How to run it (on your Mac)
Open Terminal, go to the working-model folder (the one with
lakehouse_demo.py in it), then run:
```
pip3 install streamlit     (only once - skip if already installed)
streamlit run lakehouse_demo.py
```
It opens in your browser at http://localhost:8501. Press Ctrl+C
in the terminal to stop it.

## How the output changes
There is NO Run button to press. The result updates the moment you
change ANY option - dataset, system, query, CSV/Parquet, CSV/Delta
or AQE on/off.
The big green result line, the SQL and the comparison chart all change
at once, so every choice gives a different output.

If `pip3 install streamlit` gives an error, use a virtual
environment instead:
```
python3 -m venv ~/.venvs/lakehouse-demo
~/.venvs/lakehouse-demo/bin/pip install streamlit
~/.venvs/lakehouse-demo/bin/streamlit run lakehouse_demo.py
```

## What it shows
- "What does skew look like?" - balanced vs skewed, with a chart
  (top order key: 5 lineitems vs 200).
- The runner - dataset (Balanced/Skewed), system (PostgreSQL /
  DuckDB / Spark), query (Q1-Q4), DuckDB CSV-vs-Parquet switch,
  Spark CSV-vs-Delta switch, Spark AQE on/off switch. Shows the real
  median ms, the SQL, and a bar chart of all systems for that query.
- All results tables and the findings.

## Numbers
Every number is a real median of 3 runs from the FINAL rerun on 27 Nov 2026
(PostgreSQL 19.0, DuckDB 1.4.5, Spark 3.5.7 + Delta Lake 3.3.2).
(Yuqi's dataset, 20,000 orders / 100,000 lineitems, Nov 2026).
Nothing is made up.

## Note
This demo is separate from the project report. Do not submit it
as part of the project unless the group agrees.
