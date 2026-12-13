# Structural Analysis of Global Offshore Financial Networks Using Apache Spark

Advanced Big Data Tools — Woosong University, Fall 2026. Abdigaparova Sezima and Tilavkobilov Sanjar.

## Research
Extends Kejriwal (2021), https://doi.org/10.1371/journal.pone.0248573, using ICIJ Offshore Leaks data. Compares Spark SQL and DataFrames and analyzes degree, PageRank and connected components.

## Reproduction in Google Colab
1. Download and extract this repository into Google Drive as `MyDrive/Offshore_Network_Analysis` (underscores are intentional).
2. Download the exact dataset described in [data/README.md](data/README.md).
3. Open notebooks in numerical order in Colab, using CPU runtimes and the installation cells. Use fresh runtimes between notebooks as instructed. Notebook 01 contains a historical acquisition error; use the manual download instructions if needed. Notebook 02 rebuilds processed data; notebooks 05–06 rebuild graph artifacts. Notebook 08 must select the newly generated successful benchmark if reproducing the experiment, rather than the archived run ID.
4. Preserve the archived results separately before rerunning; regenerated manifests and file fingerprints may differ.

Original environment: Python 3.13.18, Java 17, Spark 4.0.1, GraphFrames 0.10.1 (Spark 4 / Scala 2.13), local[2], driver 4g, 16 shuffle partitions, AQE enabled. The notebooks retain original Colab paths and outputs. Full local VS Code execution has not been verified.

## Notebook sequence
01 environment and dataset; 02 preprocessing; 03 SQL and DataFrame analysis; 04 controlled benchmarking; 05 graph construction; 06 centrality and components; 07 graph performance; 08 validation.

## Archived results
- SQL/DataFrame: 320 measured executions, 64 warmups, 32/32 equivalence checks.
- Directed graph: 1,614,277 vertices and 2,310,379 edges.
- Structural graph: 1,595,014 vertices and 1,899,004 edges; 98,065 components.
- Graph benchmark: 5% and 10% edge workloads, three algorithms, 18 measured executions and six warmups.
- Final validation: 40/40 checks passed.
- Final benchmark run: `reduced_20261213T212842419420Z_007a82be`; final validation run: `20261213T214233812484Z`.

Raw data, processed Parquet and large graph analytics Parquet outputs are not redistributed; regenerate them using the notebooks. Archived manifests describe the original artifacts, including omitted files. Results are local workload measurements, not AWS worker scaling. Graph centrality does not imply wrongdoing. Dataset terms and attribution remain those of the original providers.

## Local setup (optional)
Install Java 17 and Python, create a virtual environment and run `python -m pip install -r requirements.txt`. Open notebooks with the VS Code Jupyter extension. Colab-specific setup and paths require adaptation; this is not a verified local reproduction.
