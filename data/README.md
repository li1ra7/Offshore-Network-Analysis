# Structural Analysis of Global Offshore Financial Networks Using Apache Spark

**Advanced Big Data Tools — Final Examination Project**  
Woosong University, Daejeon, Republic of Korea — Fall 2026

**Authors:**
- Abdigaparova Sezima — 202312312
- Tilavkobilov Sanjar — 202312338

**Track 2:** Spark DataFrames, Spark SQL and Graph Analytics

## 1. Research Overview

This project extends the methodological questions investigated by Kejriwal (2021), *On using centrality to understand importance of entities in the Panama Papers*, using the broader ICIJ Offshore Leaks dataset.

Research paper: https://doi.org/10.1371/journal.pone.0248573

The project integrates large-scale data preprocessing, relational analytics, graph construction, centrality analysis, controlled performance benchmarking and experimental validation using Apache Spark and GraphFrames.

### Research Objectives

- Construct validated directed and undirected offshore financial networks.
- Compare Spark SQL and DataFrame correctness and computational performance.
- Analyze degree centrality, PageRank and connected components.
- Investigate centrality agreement across entity categories.
- Evaluate computational performance across multiple dataset sizes.
- Demonstrate local execution using actual research data in VS Code.

## 2. Dataset

Source: ICIJ Offshore Leaks, distributed through OpenSanctions.

- Snapshot: `20261129130024-ivv`
- Original file: `entities.ftm.json`
- Dataset size: 1.728 GiB
- Total records: 3,924,656
- Entity records: 1,614,277
- Relationship records: 2,310,379

Dataset access and acquisition instructions are available in [data/README.md](data/README.md).

Raw data and large intermediate Parquet files are not redistributed in this repository.

## 3. Repository Structure

```text
Offshore-Network-Analysis/
├── data/
├── evidence/
│   └── local_demonstration/
│       └── local_validation_summary.json
├── figures/
├── notebooks/
│   ├── 01_Environment_and_Dataset
│   ├── 02_Data_Cleaning
│   ├── 03_Spark_DataFrame_and_SQL
│   ├── 04_Controlled_Performance
│   ├── 05_GraphFrames_Setup
│   ├── 06_Graph_Centrality
│   ├── 07_Graph_Performance
│   ├── 08_Graph_Validation
│   └── 09_Local_Research_Demonstration.ipynb
├── queries/
├── results/
├── requirements.txt
├── .gitignore
└── README.md
```

Notebook names 01–08 are abbreviated above for readability.

## 4. Experimental Environments

| Configuration | Full Research | Local Demonstration |
|---|---|---|
| Platform | Google Colab | VS Code |
| Operating system | Linux | Windows |
| Python | 3.13.18 | 3.12.10 |
| Java | 17 | 17 |
| Apache Spark | 4.0.1 | 4.0.1 |
| GraphFrames | 0.10.1 | 0.10.1 |
| Scala compatibility | 2.13 | 2.13 |
| Spark master | local[2] | local[2] |
| Driver memory | 4 GB | 2 GB |
| Shuffle partitions | 16 | 8 |
| Adaptive Query Execution | Enabled | Enabled |

Google Colab was used for the full-scale research following prior discussion with the instructor. VS Code was subsequently configured and successfully tested using a validated subset of the actual research dataset.

## 5. Full Research Reproduction in Google Colab

1. Download or clone this repository.
2. Extract the project into Google Drive under `MyDrive/Offshore_Network_Analysis`. The underscores are intentional.
3. Download the exact dataset snapshot described in `data/README.md`.
4. Open the notebooks in Google Colab using CPU runtimes.
5. Execute Notebooks 01–08 in numerical order.
6. Follow the dependency installation and environment configuration cells.
7. Use fresh runtimes between notebooks where instructed.
8. Preserve archived results before generating new experimental outputs.

Notebook 01 contains a historical acquisition error. If automatic acquisition fails, follow the manual dataset download instructions.

Notebook 02 rebuilds the processed datasets, while Notebooks 05–06 rebuild graph artifacts.

When reproducing Notebook 08, select the newly generated successful benchmark run rather than the archived run identifier.

Regenerated timestamps, manifests and file fingerprints may differ from the archived experiments.

## 6. Notebook Sequence

| Notebook | Purpose |
|---|---|
| 01 | Environment configuration and dataset acquisition |
| 02 | Data cleaning, preprocessing and validation |
| 03 | Spark SQL and DataFrame analytics |
| 04 | Controlled relational performance benchmarking |
| 05 | GraphFrames configuration and graph construction |
| 06 | Centrality analysis and connected components |
| 07 | Graph performance benchmarking |
| 08 | Experimental validation and final evidence |
| 09 | Local VS Code research demonstration |

## 7. Local Reproduction in VS Code

### Prerequisites

- Python 3.12
- Java Development Kit 17
- Visual Studio Code
- VS Code Python and Jupyter extensions
- Apache Spark 4.0.1
- GraphFrames 0.10.1
- Compatible Hadoop configuration for native Windows execution

### Installation

Clone the repository:

```bash
git clone https://github.com/li1ra7/Offshore-Network-Analysis.git
cd Offshore-Network-Analysis
```

Create a Python virtual environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

The local demonstration uses the following GraphFrames Maven package:

```text
io.graphframes:graphframes-spark4_2.13:0.10.1
```

Configure `JAVA_HOME`, `HADOOP_HOME` and the Python interpreter according to the local installation paths.

The demonstration notebook contains machine-specific Windows paths that must be adjusted before execution on another computer.

### Prepare the Local Demonstration Dataset

After generating the processed directed vertices and edges using the original research notebooks, execute the following in the configured Colab Spark environment:

```python
from pyspark.sql import functions as F

vertices = spark.read.parquet(
    str(root / "data/processed/vertices_directed.parquet")
)

edges = spark.read.parquet(
    str(root / "data/processed/edges_directed.parquet")
)

sample_edges = (
    edges.orderBy(F.xxhash64("src", "dst"), "src", "dst")
    .limit(10000)
    .cache()
)

sample_ids = (
    sample_edges.select(F.col("src").alias("id"))
    .union(sample_edges.select(F.col("dst").alias("id")))
    .distinct()
)

sample_vertices = vertices.join(
    sample_ids, on="id", how="inner"
).cache()

missing_vertices = sample_ids.join(
    sample_vertices.select("id"),
    on="id",
    how="left_anti"
).count()

assert missing_vertices == 0
assert sample_edges.count() == 10000

sample_vertices.coalesce(1).write.mode("overwrite").parquet(
    "/content/local_demo_data/vertices.parquet"
)

sample_edges.coalesce(1).write.mode("overwrite").parquet(
    "/content/local_demo_data/edges.parquet"
)
```

Here, `root` is the project directory in Google Drive, and `spark` is the initialized Spark session.

Export and download the generated Parquet directories. Place them inside the local repository as follows:

```text
data/local_demo/
├── vertices.parquet/
└── edges.parquet/
```

Open `notebooks/09_Local_Research_Demonstration.ipynb` in VS Code, select the `.venv` Python kernel, adjust the environment paths and execute the cells sequentially.

## 8. Full-Scale Research Results

### Graph Construction

| Metric | Result |
|---|---:|
| Directed vertices | 1,614,277 |
| Directed edges | 2,310,379 |
| Structural vertices | 1,595,014 |
| Structural edges | 1,899,004 |
| Connected components | 98,065 |
| Largest connected component | 310,675 vertices |
| Structural mean degree | 2.3812 |
| Degree-one vertices | 69.19% |

### SQL and DataFrame Benchmarking

- Eight analytical queries.
- Four workload sizes: 25%, 50%, 75% and 100%.
- 320 measured executions.
- 64 warmup executions.
- 32/32 query equivalence checks passed.
- SQL achieved lower median runtime in 18 of 32 comparisons.
- DataFrames achieved lower median runtime in 14 comparisons.
- Geometric mean SQL speedup: 1.0087.

The results indicate comparable overall performance rather than a universally superior API.

### Centrality Agreement

| Entity Type | Spearman Correlation | Top-100 Overlap |
|---|---:|---:|
| Company | 0.812678 | 85 |
| LegalEntity | 0.002107 | 0 |
| Organization | 0.204185 | 17 |

The findings demonstrate that different centrality measures can produce substantially different interpretations of structural importance.

### Graph Performance Benchmark

| Algorithm | 5% Median Runtime | 10% Median Runtime |
|---|---:|---:|
| Directed degree | 1.0794 s | 1.5055 s |
| Structural degree | 0.8428 s | 1.7155 s |
| PageRank | 24.5370 s | 29.1662 s |

The graph benchmark contains 18 measured executions and six warmup executions.

PageRank configuration:

- Maximum iterations: 20
- Reset probability: 0.15

### Full Research Validation

**40/40 validation checks passed.**

Archived run identifiers:

- Graph benchmark: `reduced_20261213T212842419420Z_007a82be`
- Graph validation: `20261213T214233812484Z`

## 9. Verified Local Demonstration Results

The local demonstration was successfully executed in VS Code on December 14, 2026, using actual Offshore Leaks data.

| Metric | Result |
|---|---:|
| Vertices | 14,221 |
| Directed edges | 10,000 |
| SQL/DataFrame result differences | 0 |
| Duplicate vertex IDs | 0 |
| Missing endpoints | 0 |
| Observed degree sum | 20,000 |
| Expected degree sum | 20,000 |
| PageRank records | 14,221 |
| Invalid PageRank scores | 0 |
| PageRank demonstration elapsed time | 20.757 s |

### Local Validation

- PASS — Dataset vertex count
- PASS — Dataset edge count
- PASS — SQL and DataFrame equivalence
- PASS — Unique vertex identifiers
- PASS — Graph endpoint integrity
- PASS — Degree sum consistency
- PASS — PageRank vertex coverage
- PASS — PageRank score validity

**8/8 local validation checks passed.**

Machine-readable evidence:

[evidence/local_demonstration/local_validation_summary.json](evidence/local_demonstration/local_validation_summary.json)

The local demonstration verifies the portability of the tested Spark SQL, DataFrame and GraphFrames operations. It is not a full-scale reproduction or an additional controlled performance benchmark.

## 10. Individual Contributions

Both authors contributed equally to the project.

| Team Member | Primary Responsibilities | Contribution |
|---|---|---:|
| Abdigaparova Sezima | Notebooks 01–04: dataset acquisition, preprocessing, relational analytics and controlled benchmarking | 50% |
| Tilavkobilov Sanjar | Notebooks 05–08: graph construction, centrality analysis, graph benchmarking and validation | 50% |

Both authors jointly contributed to literature review, research methodology, debugging and refinement of Notebooks 07–08, interpretation of experimental results, manuscript preparation and presentation development.

## 11. Limitations and Reproducibility

- Full-scale experiments were conducted in a local two-core Spark environment.
- AWS multi-worker scalability experiments were not performed.
- Workload-size scalability should not be interpreted as distributed worker scalability.
- Local VS Code execution was verified on a real-data subset rather than the complete dataset.
- Native Windows Python worker execution remains unresolved. The successful local demonstration uses JVM-based Spark operations.
- Clean end-to-end reproduction of the complete research pipeline remains to be independently verified.
- Connected components were excluded from repeated graph performance benchmarking because of the expensive pilot execution.
- Missing jurisdiction attributes limit jurisdiction-level interpretation.

Raw data, processed Parquet files and large graph analytics artifacts are excluded from the repository. They can be regenerated using the provided notebooks and dataset access instructions.

Archived manifests describe the original research artifacts, including files omitted from the repository.

## 12. Ethical Considerations

The ICIJ Offshore Leaks dataset represents documented offshore financial relationships. Inclusion in the dataset does not establish illegal activity.

Degree centrality and PageRank describe structural properties of the encoded network and must not be interpreted as evidence of wrongdoing.

Dataset licensing, terms and attribution remain those of the original providers.

## 13. References

1. M. Kejriwal, “On using centrality to understand importance of entities in the Panama Papers,” *PLOS ONE*, vol. 16, no. 3, 2021. https://doi.org/10.1371/journal.pone.0248573
2. F. García Alvarado and A. Mandel, “The network structure of global tax evasion: Evidence from the Panama Papers,” *Journal of Economic Behavior & Organization*, vol. 197, 2022. https://doi.org/10.1016/j.jebo.2022.03.024
3. OpenSanctions — ICIJ Offshore Leaks: https://www.opensanctions.org/datasets/icij_offshoreleaks/
4. ICIJ Offshore Leaks Database: https://offshoreleaks.icij.org/
5. Apache Spark Documentation: https://spark.apache.org/docs/4.0.1/
6. GraphFrames Documentation: https://graphframes.io/

## Academic Context

Developed as the final examination research project for Advanced Big Data Tools, Woosong University, Fall 2026.