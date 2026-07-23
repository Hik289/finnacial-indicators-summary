# Financial Indicators Summary

<p align="center">
  <a href="#license"><img src="https://img.shields.io/badge/license-pending-0E7C66.svg" alt="License"></a> <a href="#paper-or-reference"><img src="https://img.shields.io/badge/paper-reference-1F4E79.svg" alt="Paper or reference"></a> <img src="https://img.shields.io/badge/language-Python-3776AB.svg" alt="Python">
</p>

<p align="center">
  <strong>Industry prosperity indicators, factor analysis, and backtest reporting utilities.</strong>
</p>

<p align="center">
  <img src="assets/readme-figure.png" alt="Financial Indicators Summary overview" width="100%">
</p>

The overview figure shows the end-to-end indicator workflow: download data, clean indicator panels, build factor views, run industry backtests, and export reports for review.

## Overview

Financial Indicators Summary is a research pipeline for collecting industry indicators, converting them into factor signals, and evaluating their behavior through backtests and organized result summaries.

## What Is Included

- `数据下载程序.py`: data download entry point.
- `gen_factor_analysis/`: factor analysis generation scripts.
- `gen_indus1_factor/`, `gen_indus2_factor/`: industry-level signal construction.
- `回测程序一级行业.py`, `回测程序二级行业.py`: backtest scripts for first- and second-level industries.
- `结果整理/`, `结果梳理.py`: result consolidation and reporting utilities.

## Quick Start

1. `git clone git@github.com:Hik289/finnacial-indicators-summary.git`
2. `python -m venv .venv && source .venv/bin/activate`
3. `python -m pip install -U pip numpy pandas scipy matplotlib openpyxl`
4. Run the data download script first, then generate factors and backtest results by industry level.

## Suggested Workflow

1. Start with the smallest runnable script or notebook listed above.
2. Keep raw data paths and credentials outside the repository.
3. Save generated figures, tables, and reports under the existing result folders.
4. When an experiment becomes stable, record the exact data window, parameters, and command used to reproduce it.

## Repository Map

- `assets/readme-figure.png`: README overview figure.
- Project scripts and notebooks: core research entry points.
- Result or report folders: generated artifacts used for analysis and review.

## Paper or Reference

No external paper link is currently attached to this project. For now, the code, notebooks, and notes in this repository are the primary reference artifact.

## License

No explicit license file is included yet. Add one before public reuse, redistribution, or package release.

## Maintenance Notes

- Add a pinned environment file if this project is prepared for external installation.
- Keep large datasets outside Git and document where each script expects them locally.
- Prefer small, named experiment outputs over overwriting shared result files.
