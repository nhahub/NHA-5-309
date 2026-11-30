# Dashboard redesign – drop-in files

1. Copy the contents of this folder over your project root (same relative paths; it replaces/adds only the files listed in `Docs/DASHBOARD_REDESIGN.md`, section 4).
2. Install the dependency floor (Streamlit >= 1.67):
   ```
   pip install -r requirements-dashboard.txt
   ```
3. Run:
   ```
   streamlit run dashboard/app.py
   ```
   Docker: `docker compose --profile streaming up -d --build dashboard`  → http://localhost:8501
4. Optional tests: `python -m pytest tests/test_dashboard.py tests/test_dashboard_theme.py -q`
