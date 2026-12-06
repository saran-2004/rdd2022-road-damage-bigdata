# RDD2022 India Road Damage Analysis — Reproducible Big Data Project

Exploratory big-data analysis of the RDD2022 India road-damage annotations with Hadoop HDFS and Apache Spark (feature ETL, KMeans clustering, FP-Growth).

![Representative images, clusters 0–4](results/final_analysis/k15_representative_boxes_part1.png)

| Silhouette score (K=2–15) | Cluster feature profiles (K=15) |
|---|---|
| ![Silhouette](results/final_analysis/silhouette_scores_k2_k15.png) | ![Heatmap](results/final_analysis/cluster_feature_heatmap_k15.png) |

## 1. Project overview

This project analyses road-damage annotations from the **RDD2022 India** dataset using Apache Hadoop HDFS and Apache Spark. The pipeline converts XML annotations into image-level features, analyses damage-bearing images with KMeans clustering, mines damage-class co-occurrence patterns with FP-Growth, and creates visualisations and annotated representative-image grids.

The project is an **annotation-based exploratory big-data analysis**. It is not a road-damage detection model: KMeans assigns images to numerical-feature clusters, and the bounding boxes shown in the representative-image figures are read from the original XML ground-truth annotations.

### Objectives

1. Extract structured, image-level features from the RDD2022 India XML annotation files.
2. Store and process the feature dataset using HDFS and Spark.
3. Evaluate KMeans clustering over several values of *K*.
4. Visualise clustering quality, cluster sizes, and cluster feature profiles.
5. inspect representative images and their original annotation boxes.
6. Use FP-Growth to find frequent combinations of damage classes and association rules.
7. Preserve outputs and document the commands needed to rerun the analysis.

## 2. Technologies and environment

The following versions were reported for the project environment. Verify them on the machine where the project is rerun, because local installations can differ.

| Component | Reported version / environment | Purpose |
|---|---|---|
| Operating system | Ubuntu under WSL on Windows | Development environment |
| Hadoop | 3.3.6 | HDFS distributed file storage |
| Apache Spark / PySpark | 4.2.0 | Distributed ETL, KMeans, and FP-Growth |
| Java | OpenJDK 17.0.20.1 | JVM required by the reported Spark environment |
| Python | 3.13.5 | PySpark scripts and local analysis |
| pandas / matplotlib | Used by the local visualisation script | CSV handling and plots |
| Dataset annotations | XML | Image-level damage labels and bounding boxes |
| Feature/result storage | Parquet on HDFS | Structured analysis outputs |

### Check the environment

Run these commands in a Linux (or WSL Ubuntu) terminal:

```bash
java -version
python3 --version
hadoop version
spark-submit --version
jps
```

The `jps` command should show the Hadoop NameNode and DataNode processes when HDFS is running. A SecondaryNameNode may also appear in this setup.

> **Version note:** The version numbers above are the versions previously reported for this project, not a guarantee that every machine has exactly those versions. Note any differences when you rerun the project.

## 3. Dataset

The project uses the **India portion of the RDD2022 road-damage dataset**, with images and XML annotations stored locally. The paths used in the development environment were:

```text
Images:
<DATASET_DIR>/India/train/images

XML annotations:
<DATASET_DIR>/India/train/annotations/xmls
```

Download the dataset from the official RDD2022 release on [figshare](https://figshare.com/articles/dataset/RDD2022_-_The_multi-national_Road_Damage_Dataset_released_through_CRDDC_2022/21431547) (paper: [arXiv:2209.08538](https://arxiv.org/abs/2209.08538)) and extract the India portion. This repository does not redistribute the raw images or XML annotations.

The local scripts read two environment variables:

```bash
export RDD_DATASET_DIR=/path/to/RDD2022_India      # folder containing India/train/...
export RDD_PROJECT_DIR=/path/to/this/repo           # optional; defaults to the repo root
```

### Verified feature-data counts

The feature Parquet contained the following counts:

| Measure | Count |
|---|---:|
| Total feature rows / images represented | 7,706 |
| Images with at least one annotated damage instance | 3,223 |
| Rows with no annotated damage instance | 4,483 |
| Total annotated damage instances | 6,831 |
| Images containing more than one damage class | 1,049 |

The first three values describe rows in the generated feature Parquet. The damage-instance and multi-class counts were reported by the project's earlier validation. Recheck these values after rebuilding the feature file.

## 4. Project structure

The main scripts and generated local analysis artifacts used in the workflow are:

```text
RDD2022_BigData_Project/
├── scripts/
│   ├── rdd2022_person1.py
│   ├── rdd2022_person2.py
│   ├── stage3a_kmeans.py
│   ├── stage3b_fpgrowth.py
│   ├── stage3c_visualize.py
│   ├── stage3d_representatives.py
│   └── stage3e_cluster_image_grid.py
└── results/
    └── final_analysis/
        ├── kmeans_metrics_final_k2_k15.csv
        ├── kmeans_metrics_k2_k15.csv
        ├── cluster_summary_final_k15.csv
        ├── cluster_summary_k2_k15.csv
        ├── silhouette_scores_k2_k15.png
        ├── kmeans_wcss_elbow_k2_k15.png
        ├── cluster_sizes_k15.png
        ├── cluster_feature_heatmap_k15.png
        ├── representative_images_k15.csv
        ├── representative_bbox_audit_k15.csv
        ├── k15_representative_boxes_part1.png
        ├── k15_representative_boxes_part2.png
        ├── k15_representative_boxes_part3.png
        └── representative_images_k15_annotated/
```

This is the **analysis-related structure**, not an exhaustive listing of every file in the repository. The local `results/final_analysis/` artifacts are generated by the analysis scripts and should be present before using figures or tables that refer to them.

### Script responsibilities

| Script | Responsibility |
|---|---|
| `scripts/rdd2022_person1.py` | Reads XML annotations and creates image-level features in Parquet on HDFS. |
| `scripts/rdd2022_person2.py` | Performs the earlier feature-data validation/counting checks; it is not the current KMeans or FP-Growth implementation. |
| `scripts/stage3a_kmeans.py` | Standardises the selected features, evaluates K=2–15, and saves KMeans metrics, cluster assignments, and cluster summaries. |
| `scripts/stage3b_fpgrowth.py` | Builds damage-class transactions from all damage-bearing images and saves frequent itemsets and association rules. |
| `scripts/stage3c_visualize.py` | Creates the KMeans metrics plots and cluster-feature heatmap from the local CSV results. |
| `scripts/stage3d_representatives.py` | Selects two high-`severity_score` representative candidates per K=15 cluster and checks whether the corresponding local image files exist. |
| `scripts/stage3e_cluster_image_grid.py` | Creates representative-image grids with ground-truth boxes read from the original XML annotations. |

## 5. Data and HDFS layout

The feature Parquet path used by the pipeline is:

```text
hdfs://localhost:9000/rdd2022/india/features/india_features.parquet
```

The newer KMeans validation outputs are written separately from the older results:

```text
/rdd2022/india/results/kmeans_validation/
├── metrics
├── clustered_images
└── cluster_summary
```

The newer FP-Growth outputs are:

```text
/rdd2022/india/results/fpgrowth_all_damaged/
├── frequent_itemsets
├── association_rules
└── association_rules_csv
```

Older analysis paths, including `/rdd2022/india/results/kmeans_results.parquet` and the older association-rule directories, were preserved rather than overwritten by these revised runs.

### Check HDFS

```bash
hdfs dfs -ls /rdd2022/india
hdfs dfs -ls /rdd2022/india/features
hdfs dfs -ls /rdd2022/india/results
hdfs dfs -du -h /rdd2022/india/features/india_features.parquet
```

The feature path must exist before running the KMeans or FP-Growth stages.

## 6. Reproducing the workflow

Run commands from the project root. For example:

```bash
git clone https://github.com/<your-username>/<repo-name>.git
cd <repo-name>
python3 -m pip install -r requirements.txt
```

### Step 1 — Start and verify HDFS

Check Hadoop processes:

```bash
jps
```

If the NameNode and DataNode are not running, start HDFS using the configured Hadoop installation:

```bash
start-dfs.sh
```

Check again:

```bash
jps
hdfs dfs -ls /
```

If Hadoop does not start, resolve the local Hadoop configuration/service problem before proceeding. The precise Hadoop configuration files and service setup can differ by installation.

### Step 2 — Create the HDFS project directories

```bash
hdfs dfs -mkdir -p /rdd2022/india/features
hdfs dfs -mkdir -p /rdd2022/india/results
hdfs dfs -mkdir -p /rdd2022/india/annotations
```

Upload the XML annotations, which the feature-extraction script reads from HDFS:

```bash
hdfs dfs -put "$RDD_DATASET_DIR"/India/train/annotations/xmls/*.xml /rdd2022/india/annotations/
```

### Step 3 — Extract features from XML annotations

Run the feature-extraction script:

```bash
python3 -m py_compile scripts/rdd2022_person1.py
spark-submit scripts/rdd2022_person1.py
```

Then verify the expected output path:

```bash
hdfs dfs -ls /rdd2022/india/features
```

Expected feature output:

```text
/rdd2022/india/features/india_features.parquet
```

**Important:** The script uses the paths/configuration defined in its source. Before running it on another machine, inspect `scripts/rdd2022_person1.py` and update any hard-coded image, annotation, or HDFS paths to match that machine. Do not assume the script automatically discovers the dataset root.

### Step 4 — Run the earlier feature validation

```bash
python3 -m py_compile scripts/rdd2022_person2.py
spark-submit scripts/rdd2022_person2.py
```

This is the earlier validation/counting stage. The revised KMeans and FP-Growth analyses are implemented in the dedicated `stage3a` and `stage3b` scripts.

### Step 5 — Run KMeans validation

```bash
python3 -m py_compile scripts/stage3a_kmeans.py
spark-submit scripts/stage3a_kmeans.py
```

The script reads `india_features.parquet`, keeps damage-bearing images, drops rows with missing selected features, standardises the selected feature vector, evaluates K=2 through K=15, and writes its outputs under:

```text
/rdd2022/india/results/kmeans_validation
```

The feature vector contains these nine fields:

```text
count_D00
count_D10
count_D20
count_D40
area_ratio_D00
area_ratio_D10
area_ratio_D20
area_ratio_D40
damage_class_count
```

`severity_score` is **not** included in the KMeans feature vector. It is used by the representative-image script to rank candidate images within each cluster.

### Step 6 — Export KMeans outputs for local visualisation

The metrics and cluster summary used by the local visualisation script are stored as CSV files under `results/final_analysis/`. In the original workflow, HDFS Parquet outputs were downloaded/merged to create those CSV files.

First create the local output directory if needed:

```bash
mkdir -p results/final_analysis
```

List the actual HDFS output directories:

```bash
hdfs dfs -ls /rdd2022/india/results/kmeans_validation
hdfs dfs -ls /rdd2022/india/results/kmeans_validation/metrics
hdfs dfs -ls /rdd2022/india/results/kmeans_validation/cluster_summary
```

If the outputs are Parquet directories, export them to CSV using Spark or the project's existing export procedure. Do not simply rename a Parquet file to `.csv`; Parquet is a binary columnar format. The expected local files consumed by the visualisation stage are:

```text
results/final_analysis/kmeans_metrics_k2_k15.csv
results/final_analysis/cluster_summary_k2_k15.csv
```

The final plot script also produces consolidated files named `kmeans_metrics_final_k2_k15.csv` and `cluster_summary_final_k15.csv`.

### Step 7 — Generate KMeans visualisations

After the required local CSV files are present:

```bash
python3 -m py_compile scripts/stage3c_visualize.py
python3 scripts/stage3c_visualize.py
```

Expected figures:

- `results/final_analysis/silhouette_scores_k2_k15.png`
- `results/final_analysis/kmeans_wcss_elbow_k2_k15.png`
- `results/final_analysis/cluster_sizes_k15.png`
- `results/final_analysis/cluster_feature_heatmap_k15.png`

The script relies on local Python plotting/data libraries. If imports fail, install the missing dependencies in the Python environment used for the script, for example:

```bash
python3 -m pip install pandas matplotlib
```

If your environment is externally managed, use the project's virtual environment rather than forcing a system-wide pip installation.

### Step 8 — Run FP-Growth

```bash
python3 -m py_compile scripts/stage3b_fpgrowth.py
spark-submit scripts/stage3b_fpgrowth.py
```

The revised transaction population includes every image where `total_instances > 0`—both single-class and multi-class damage-bearing images. The reported population is 3,223 images.

The saved HDFS outputs are:

```text
/rdd2022/india/results/fpgrowth_all_damaged/frequent_itemsets
/rdd2022/india/results/fpgrowth_all_damaged/association_rules
/rdd2022/india/results/fpgrowth_all_damaged/association_rules_csv
```

The CSV export converts the array-valued `antecedent` and `consequent` columns into text so they can be written by Spark's CSV data source.

Inspect the generated rules:

```bash
hdfs dfs -cat /rdd2022/india/results/fpgrowth_all_damaged/association_rules_csv/part-*.csv
```

The CSV output should contain a header and the generated rule rows. If the script is rerun, its output directory is overwritten by the script's configured write mode; preserve any results you need before rerunning.

### Step 9 — Select representative images

```bash
python3 -m py_compile scripts/stage3d_representatives.py
python3 scripts/stage3d_representatives.py
```

The script reads the K=15 cluster assignments, selects two candidates per cluster using the highest `severity_score` in that cluster, and checks for the matching local image files.

Expected CSV:

```text
results/final_analysis/representative_images_k15.csv
```

The reported run checked 30 candidate images and found all 30 local image files.

### Step 10 — Generate annotated representative-image grids

```bash
python3 -m py_compile scripts/stage3e_cluster_image_grid.py
python3 scripts/stage3e_cluster_image_grid.py
```

Expected grid figures:

```text
results/final_analysis/k15_representative_boxes_part1.png
results/final_analysis/k15_representative_boxes_part2.png
results/final_analysis/k15_representative_boxes_part3.png
```

The grids cover clusters 0–4, 5–9, and 10–14, respectively. Bounding boxes and damage labels are read from the XML annotation files. They are ground-truth annotations, not KMeans predictions.

### Step 11 — Check the generated artifacts

```bash
ls -lh results/final_analysis/
```

Check that the expected CSV and PNG files exist before referring to them. If a stage fails, resolve that stage before interpreting downstream outputs.

## 7. KMeans methodology and results

### Method

1. Read the image-level feature Parquet from HDFS.
2. Filter to images with `total_instances > 0`.
3. Select the nine features listed in Section 6.
4. Remove rows with null values in the selected feature vector.
5. Standardise the feature vector using Spark ML's `StandardScaler` with `withMean=True` and `withStd=True`.
6. Evaluate K from 2 through 15.
7. Record silhouette score and WCSS (`trainingCost`) for each K.
8. Use the K=15 assignments for the current cluster summary and visualisation artifacts.

### Best score in the tested range

| Metric | Result |
|---|---:|
| K selected for the current visual analysis | 15 |
| Silhouette score at K=15 | 0.5336528 |
| WCSS at K=15 | 6366.7276 |
| Evaluated range | K=2–15 |

K=15 had the highest silhouette score among the values tested in the reported run. This makes it the best-scoring candidate **within that tested range**, not proof that 15 clusters is universally optimal. Cluster-size imbalance and interpretability must also be considered.

### Interpretation and limitations

- The silhouette score evaluates how well-separated the resulting clusters are under the chosen distance and feature representation.
- WCSS normally decreases as K increases, so it should be interpreted with the elbow plot and other evidence rather than in isolation.
- The cluster-size plot shows uneven cluster sizes, including small clusters. These may represent uncommon feature patterns or outliers and should not automatically be described as distinct real-world road-severity categories.
- The cluster-feature heatmap displays standardised feature profiles; positive and negative values are relative to the scaling used for the clustering.
- KMeans is unsupervised. Cluster IDs are arbitrary labels, not ordered severity classes.
- `severity_score` is a project-defined score derived from annotation features. Unless independently validated, it should not be described as a validated engineering or operational measure of road severity.

## 8. Representative-image analysis

The current visual analysis uses K=15, with two high-`severity_score` candidates selected within each cluster. The reported run verified 30 image files, with no missing files.

Supporting artifacts:

```text
results/final_analysis/representative_images_k15.csv
results/final_analysis/representative_bbox_audit_k15.csv
results/final_analysis/representative_images_k15_annotated/
```

The three summary grids are:

| File | Clusters shown |
|---|---|
| `k15_representative_boxes_part1.png` | 0–4 |
| `k15_representative_boxes_part2.png` | 5–9 |
| `k15_representative_boxes_part3.png` | 10–14 |

These examples help visually inspect the images assigned to each cluster. Because candidates are selected by `severity_score`, they are not necessarily the points closest to the cluster centroid. The XML bounding boxes are ground-truth annotations, and no prediction performance is evaluated by these figures.

## 9. FP-Growth methodology and results

### Transaction construction

Each damage-bearing image becomes one transaction. The transaction contains the damage-class labels present in that image, drawn from D00, D10, D20, and D40. Images with no annotated damage instance are excluded.

Reported configuration and outputs:

| Setting / measure | Value |
|---|---:|
| Transaction population | 3,223 damage-bearing images |
| Minimum support | 0.05 |
| Minimum confidence in the revised run | 0.20 |
| Frequent itemsets saved | 7 |
| Association rules saved | 9 |

The initial confidence threshold of 0.50 produced no rules in the revised all-damaged-image run, so the threshold was reduced to 0.20 to inspect more candidate rules. These thresholds are analysis settings, not claims of statistical significance.

### Frequent itemsets

| Itemset | Frequency |
|---|---:|
| D20 | 1,758 |
| D40 | 1,530 |
| D00 | 1,109 |
| D40, D20 | 549 |
| D00, D20 | 445 |
| D00, D40 | 363 |
| D00, D40, D20 | 168 |

### Association-rule interpretation

The reported nine generated rules all had lift below 1. For example, the rule `{D00, D40} → {D20}` had support of approximately 0.0521, confidence of approximately 0.4628, and lift of approximately 0.8485.

A lift below 1 indicates that the observed co-occurrence is lower than the independence baseline for the rule's antecedent and consequent in this dataset. Therefore, these rules should **not** be presented as positive associations stronger than independence. Association rules describe co-occurrence and do not establish causation.

## 10. Output inventory

### Local outputs

| Output | Description |
|---|---|
| `kmeans_metrics_final_k2_k15.csv` | Consolidated KMeans evaluation metrics |
| `kmeans_metrics_k2_k15.csv` | KMeans metrics used for plotting |
| `cluster_summary_final_k15.csv` | Consolidated K=15 cluster summary |
| `cluster_summary_k2_k15.csv` | K=15 cluster summary export |
| `silhouette_scores_k2_k15.png` | Silhouette comparison for K=2–15 |
| `kmeans_wcss_elbow_k2_k15.png` | WCSS curve for K=2–15 |
| `cluster_sizes_k15.png` | Image counts by cluster |
| `cluster_feature_heatmap_k15.png` | Standardised feature profiles by cluster |
| `representative_images_k15.csv` | Two selected representative candidates per cluster |
| `representative_bbox_audit_k15.csv` | Audit of annotation-box processing |
| `k15_representative_boxes_part1.png` | Annotated representative images for clusters 0–4 |
| `k15_representative_boxes_part2.png` | Annotated representative images for clusters 5–9 |
| `k15_representative_boxes_part3.png` | Annotated representative images for clusters 10–14 |

### HDFS outputs

| HDFS path | Contents |
|---|---|
| `/rdd2022/india/features/india_features.parquet` | Image-level features generated from XML |
| `/rdd2022/india/results/kmeans_validation/metrics` | KMeans evaluation metrics |
| `/rdd2022/india/results/kmeans_validation/clustered_images` | Cluster assignments |
| `/rdd2022/india/results/kmeans_validation/cluster_summary` | Cluster summary |
| `/rdd2022/india/results/fpgrowth_all_damaged/frequent_itemsets` | FP-Growth frequent itemsets |
| `/rdd2022/india/results/fpgrowth_all_damaged/association_rules` | FP-Growth association rules |
| `/rdd2022/india/results/fpgrowth_all_damaged/association_rules_csv` | CSV-readable association rules |

## 11. Troubleshooting

### HDFS commands fail or HDFS is unavailable

```bash
jps
start-dfs.sh
hdfs dfs -ls /
```

Start HDFS only when it is not already running. If startup fails, check the Hadoop configuration and logs for the local installation.

### Feature Parquet not found

```bash
hdfs dfs -ls /rdd2022/india/features
```

Run the feature-extraction stage after checking that the local image and XML paths inside the script are correct.

### Spark script fails before analysis

```bash
python3 -m py_compile scripts/stage3a_kmeans.py
python3 -m py_compile scripts/stage3b_fpgrowth.py
```

A successful compile checks Python syntax only; it does not guarantee that Spark can access HDFS, that input schemas match, or that the script will finish successfully.

### CSV export fails on array columns

Spark's CSV data source does not support array-valued columns directly. In the FP-Growth CSV export, `antecedent` and `consequent` should be converted to strings (for example with `concat_ws`) before writing CSV. The Parquet outputs can retain array columns.

### Visualisation script cannot find CSV inputs

Check the files under `results/final_analysis/`:

```bash
ls -lh results/final_analysis/
```

The visualisation script expects the KMeans metrics and cluster-summary CSVs. Export the corresponding HDFS Parquet outputs to CSV if those files are missing; do not rename Parquet data as CSV.

### Representative images are missing

Check that `RDD_DATASET_DIR` points to the local RDD2022 India folder, and check the filenames in `representative_images_k15.csv`.

## 12. Reproducibility notes and limitations

- **Local paths:** Set `RDD_DATASET_DIR` (and optionally `RDD_PROJECT_DIR`) for the local scripts; HDFS scripts assume `hdfs://localhost:9000`.
- **Dataset availability:** The raw dataset is not included in this README. Reproduction requires access to the same image and XML files.
- **Output state:** HDFS output paths may be overwritten by scripts that use Spark's `mode("overwrite")`. Preserve prior outputs before rerunning if they are needed for comparison.
- **Runtime determinism:** A fixed random seed is used in the KMeans script, but library versions, data changes, or differences in input rows can affect results.
- **Feature design:** The selected KMeans features represent damage counts, area ratios, and number of damage classes. Results depend on these choices and the preprocessing pipeline.
- **Severity score:** `severity_score` is a project-defined annotation-derived score and is not independently validated.
- **Clustering:** Clusters are exploratory groups; cluster IDs are not ordered labels and do not establish causal or semantic categories by themselves.
- **FP-Growth:** The support/confidence settings affect which itemsets and rules are returned. Rules are associations, not causal findings.
- **Bounding boxes:** The representative-image grids display original XML ground-truth annotations; they are not KMeans or object-detection predictions.
- **Rebuilding local plots:** The plotting stage depends on the exported local CSV files being consistent with the HDFS run being documented.
- **Reported results:** The counts and metrics in this README are the results reported for the current project run. Re-run the stages and compare the generated files before claiming that a fresh execution reproduces them exactly.

## 13. Conclusion

The project demonstrates a reproducible big-data workflow for converting road-damage XML annotations into image-level features, processing the features with Spark, evaluating KMeans clustering, exploring damage-class co-occurrence with FP-Growth, and generating visual inspection artifacts.

In the reported run, K=15 achieved the highest silhouette score among K=2–15, although cluster sizes were uneven and the result should be interpreted as exploratory. FP-Growth produced seven frequent itemsets and nine rules at the revised thresholds; all reported rule lifts were below 1. The representative-image grids provide visual context using original XML annotations, rather than predictions from a trained detection model.

## Acknowledgements and license

Dataset: Arya, D. et al., *RDD2022: A multi-national image dataset for automatic Road Damage Detection* ([arXiv:2209.08538](https://arxiv.org/abs/2209.08538)). The annotated example images in `results/` are derived from RDD2022 images and remain subject to the dataset's license. Code in this repository is released under the MIT License (see `LICENSE`).
