# Archived timestamp notebooks

`event_ts_analysis.ipynb` and `event_ts_no_account_analysis.ipynb` are preserved for reading historical results. Before repository reorganization, the modules `analysis.event_ts_analysis` and `analysis.event_ts_no_account`, Markdown reports, and supporting CSVs/figures were already missing from the checkout. These two notebooks therefore cannot yet be rerun end to end.

Source CSV paths have been updated relative to the project root. If restored, analysis outputs will be written to `reports/event_ts_results/` and `reports/event_ts_no_account_results/`. Restore the analysis modules and regenerate supporting files before rerunning; changing paths does not restore missing dependencies.

The current model's timestamp features are in [features.py](../../src/session_scoring/features.py), and the active training workflow is in [training.ipynb](../training.ipynb).
