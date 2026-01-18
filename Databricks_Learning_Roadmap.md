# Databricks Learning Roadmap

## Introduction to Databricks

### What is Databricks?
Databricks is a unified analytics platform built on Apache Spark that combines data engineering, data science, and business analytics in a single collaborative environment.

**Key Components:**
- **Workspace**: Collaborative environment for notebooks, libraries, and experiments
- **Clusters**: Managed Spark clusters for computation
- **Jobs**: Scheduled execution of notebooks and scripts
- **Delta Lake**: ACID transaction layer for data lakes
- **MLflow**: Machine learning lifecycle management
- **SQL Analytics**: SQL-based analytics and BI tools

---

## Phase 1: Databricks Fundamentals

### 1.1 Workspace Basics

#### Workspace Structure
```python
# Workspace folders:
# /Workspace
# ├── /Users
# ├── /Shared
# └── /Repos
```

#### Create and Run Notebooks
```python
# Example: First notebook
print("Hello Databricks!")
spark.version
display(spark.range(10))
```

#### Magic Commands
```python
# Language switching
%python
%sql
%scala
%r
%sh
%md

# File system
%fs ls /
%fs head /path/to/file

# Execute notebook
%run /path/to/notebook
```

### 1.2 Cluster Management

#### Cluster Types
- **All-Purpose Clusters**: Interactive analysis and development
- **Job Clusters**: Automated job execution

#### Create Cluster (UI or API)
```python
# Cluster configuration example
cluster_config = {
    "cluster_name": "my-cluster",
    "spark_version": "11.3.x-scala2.12",
    "node_type_id": "i3.xlarge",
    "num_workers": 2,
    "autoscale": {
        "min_workers": 1,
        "max_workers": 4
    }
}
```

#### Cluster Libraries
```python
# Install library via UI or notebook
%pip install pandas matplotlib seaborn
```

### 1.3 DBFS (Databricks File System)

#### DBFS Structure
```python
# DBFS paths
dbutils.fs.ls("/")
dbutils.fs.ls("/FileStore")
dbutils.fs.ls("/databricks-datasets")

# Mount external storage (example for AWS S3)
dbutils.fs.mount(
    source = "s3a://bucket-name",
    mount_point = "/mnt/my-data",
    extra_configs = {"fs.s3a.access.key": "KEY", "fs.s3a.secret.key": "SECRET"}
)
```

#### Read/Write Files
```python
# Read CSV
df = spark.read.csv("/databricks-datasets/samples/iris.csv", header=True, inferSchema=True)

# Write Parquet
df.write.mode("overwrite").parquet("/mnt/output/iris.parquet")

# Using dbutils
dbutils.fs.put("/mnt/output/test.txt", "Hello from Databricks!", True)
content = dbutils.fs.head("/mnt/output/test.txt")
```

---

## Phase 2: Apache Spark on Databricks

### 2.1 Spark DataFrames

#### Create DataFrame
```python
# From Python list
data = [("Alice", 25), ("Bob", 30), ("Charlie", 35)]
df = spark.createDataFrame(data, ["name", "age"])
display(df)

# From Pandas
import pandas as pd
pdf = pd.DataFrame({"name": ["Alice", "Bob"], "age": [25, 30]})
df = spark.createDataFrame(pdf)

# Read from file
df = spark.read.parquet("/path/to/file.parquet")
```

#### Basic Operations
```python
# Select columns
df.select("name", "age").show()

# Filter rows
df.filter(df.age > 25).show()
df.where("age > 25").show()

# Add column
df.withColumn("age_plus_10", df.age + 10).show()

# Group and aggregate
df.groupBy("name").agg({"age": "avg"}).show()

# Sort
df.orderBy("age", ascending=False).show()
```

### 2.2 Spark SQL

#### Register Table
```python
# Register temp view
df.createOrReplaceTempView("people")

# Query with SQL
result = spark.sql("""
    SELECT name, age
    FROM people
    WHERE age > 25
    ORDER BY age DESC
""")
display(result)
```

#### SQL in Notebooks
```sql
%sql
SELECT name, AVG(age) as avg_age
FROM people
GROUP BY name
ORDER BY avg_age DESC
```

### 2.3 Transformations and Actions

#### Transformations (Lazy)
```python
# Select
df1 = df.select("name", "age")

# Filter
df2 = df.filter(df.age > 25)

# Join
df3 = df1.join(df2, "name", "inner")

# Transformations are lazy - nothing executed yet
```

#### Actions (Eager)
```python
# Show
df.show()

# Count
count = df.count()

# Collect (bring to driver)
rows = df.collect()

# Take
first_10 = df.take(10)

# Write (action)
df.write.parquet("/path/to/output")
```

---

## Phase 3: Delta Lake

### 3.1 Delta Lake Basics

#### What is Delta Lake?
- ACID transactions on data lakes
- Schema enforcement and evolution
- Time travel (data versioning)
- Efficient upserts and deletes

#### Create Delta Table
```python
# Write as Delta
df.write.format("delta").mode("overwrite").save("/mnt/delta/table")

# Read Delta
delta_df = spark.read.format("delta").load("/mnt/delta/table")

# Create managed table
df.write.format("delta").mode("overwrite").saveAsTable("people_delta")
```

### 3.2 Delta Operations

#### Insert/Append
```python
new_data = spark.createDataFrame([("David", 40)], ["name", "age"])
new_data.write.format("delta").mode("append").save("/mnt/delta/table")
```

#### Update
```python
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/mnt/delta/table")
delta_table.update(
    condition = "age < 30",
    set = {"age": "age + 1"}
)
```

#### Delete
```python
delta_table.delete("age > 100")
```

#### Merge (Upsert)
```python
updates = spark.createDataFrame([("Alice", 26), ("Eve", 28)], ["name", "age"])

delta_table.alias("target").merge(
    updates.alias("source"),
    "target.name = source.name"
).whenMatchedUpdate(
    set = {"age": "source.age"}
).whenNotMatchedInsert(
    values = {"name": "source.name", "age": "source.age"}
).execute()
```

### 3.3 Time Travel

#### Version History
```python
# Show history
delta_table.history().show()

# Read specific version
df_v0 = spark.read.format("delta").option("versionAsOf", 0).load("/mnt/delta/table")

# Read as of timestamp
df_ts = spark.read.format("delta").option("timestampAsOf", "2024-01-01").load("/mnt/delta/table")
```

#### Restore
```python
# Restore to version
delta_table.restoreToVersion(2)

# Restore to timestamp
delta_table.restoreToTimestamp("2024-01-01")
```

---

## Phase 4: Data Engineering

### 4.1 ETL Pipelines

#### Extract
```python
# Read from multiple sources
bronze_df = spark.read.format("json").load("/mnt/raw/events/*.json")
```

#### Transform
```python
from pyspark.sql.functions import col, to_timestamp, current_timestamp

silver_df = bronze_df \
    .withColumn("timestamp", to_timestamp(col("event_time"))) \
    .withColumn("processed_at", current_timestamp()) \
    .filter(col("status") == "active") \
    .dropDuplicates(["event_id"])
```

#### Load
```python
# Write to Delta
silver_df.write \
    .format("delta") \
    .mode("append") \
    .partitionBy("date") \
    .save("/mnt/silver/events")
```

### 4.2 PySpark Functions

#### Common Functions
```python
from pyspark.sql.functions import *

df = df \
    .withColumn("upper_name", upper(col("name"))) \
    .withColumn("year", year(col("date"))) \
    .withColumn("age_category", when(col("age") < 30, "Young").otherwise("Mature"))
```

#### Window Functions
```python
from pyspark.sql.window import Window

window = Window.partitionBy("department").orderBy(col("salary").desc())

df.withColumn("rank", rank().over(window)).show()
df.withColumn("row_num", row_number().over(window)).show()
```

### 4.3 Jobs and Scheduling

#### Create Job (UI)
1. Workspace → Workflows → Jobs
2. Create Job
3. Configure tasks (notebooks, JARs, Python scripts)
4. Set schedule (cron expression)
5. Configure alerts

#### Run Job Programmatically
```python
# Using Databricks API
import requests

job_config = {
    "name": "Daily ETL",
    "tasks": [{
        "task_key": "etl_task",
        "notebook_task": {
            "notebook_path": "/Users/me/etl_notebook",
            "base_parameters": {"date": "2024-01-01"}
        },
        "existing_cluster_id": "cluster-id"
    }],
    "schedule": {
        "quartz_cron_expression": "0 0 2 * * ?",
        "timezone_id": "UTC"
    }
}
```

---

## Phase 5: Machine Learning with MLflow

### 5.1 MLflow Tracking

#### Track Experiments
```python
import mlflow
import mlflow.sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score

# Start run
with mlflow.start_run(run_name="rf_model"):
    # Train model
    model = RandomForestClassifier(n_estimators=100)
    model.fit(X_train, y_train)
    
    # Predict
    predictions = model.predict(X_test)
    accuracy = accuracy_score(y_test, predictions)
    
    # Log parameters
    mlflow.log_param("n_estimators", 100)
    mlflow.log_param("max_depth", None)
    
    # Log metrics
    mlflow.log_metric("accuracy", accuracy)
    
    # Log model
    mlflow.sklearn.log_model(model, "model")
```

#### View Experiments
```python
# List experiments
experiments = mlflow.search_experiments()
display(experiments)

# Get runs
runs = mlflow.search_runs(experiment_ids=["0"])
display(runs)
```

### 5.2 Model Registry

#### Register Model
```python
# Log and register
with mlflow.start_run():
    mlflow.sklearn.log_model(
        model,
        "model",
        registered_model_name="iris_classifier"
    )
```

#### Transition Model Stage
```python
from mlflow.tracking import MlflowClient

client = MlflowClient()

# Transition to staging
client.transition_model_version_stage(
    name="iris_classifier",
    version=1,
    stage="Staging"
)

# Transition to production
client.transition_model_version_stage(
    name="iris_classifier",
    version=1,
    stage="Production"
)
```

#### Load Model
```python
# Load from registry
model = mlflow.pyfunc.load_model("models:/iris_classifier/Production")

# Predict
predictions = model.predict(new_data)
```

### 5.3 AutoML

#### Run AutoML
```python
from databricks import automl

summary = automl.classify(
    dataset=train_df,
    target_col="label",
    primary_metric="f1",
    timeout_minutes=30
)

# Get best model
best_model = summary.best_trial.load_model()
```

---

## Phase 6: SQL Analytics

### 6.1 SQL Endpoints

#### Create SQL Endpoint
- Workspace → SQL → SQL Endpoints
- Create endpoint (serverless or classic)
- Configure size and scaling

#### Query Data
```sql
-- Query Delta table
SELECT 
    department,
    COUNT(*) as employee_count,
    AVG(salary) as avg_salary
FROM employees
GROUP BY department
ORDER BY avg_salary DESC
```

### 6.2 Dashboards

#### Create Dashboard
```sql
-- Example: Sales dashboard

-- Widget 1: Total sales
SELECT SUM(amount) as total_sales
FROM sales
WHERE date >= '2024-01-01'

-- Widget 2: Sales by region
SELECT 
    region,
    SUM(amount) as total
FROM sales
WHERE date >= '2024-01-01'
GROUP BY region

-- Widget 3: Top products
SELECT 
    product,
    SUM(amount) as revenue
FROM sales
WHERE date >= '2024-01-01'
GROUP BY product
ORDER BY revenue DESC
LIMIT 10
```

---

## Phase 7: Best Practices and Optimization

### 7.1 Performance Optimization

#### Caching
```python
# Cache DataFrame
df.cache()
df.count()  # Triggers caching

# Unpersist
df.unpersist()
```

#### Partitioning
```python
# Partition on write
df.write \
    .format("delta") \
    .partitionBy("year", "month") \
    .save("/mnt/data/partitioned")

# Repartition in memory
df_repartitioned = df.repartition(10, "category")
```

#### Optimize Delta Tables
```python
# Optimize (compaction)
spark.sql("OPTIMIZE delta.`/mnt/delta/table`")

# Z-ordering
spark.sql("OPTIMIZE delta.`/mnt/delta/table` ZORDER BY (date, category)")

# Vacuum (clean old files)
spark.sql("VACUUM delta.`/mnt/delta/table` RETAIN 168 HOURS")
```

### 7.2 Security Best Practices

#### Secrets Management
```python
# Use Databricks secrets
password = dbutils.secrets.get(scope="my-scope", key="db-password")

# Never hardcode credentials
# DON'T DO: password = "mysecretpassword"
```

#### Access Control
- Use Unity Catalog for governance
- Set table/view permissions
- Use service principals for jobs

### 7.3 Code Organization

#### Use Widgets for Parameterization
```python
# Create widget
dbutils.widgets.text("date", "2024-01-01", "Processing Date")

# Get widget value
processing_date = dbutils.widgets.get("date")

# Use in code
df = spark.read.parquet(f"/mnt/data/date={processing_date}")
```

#### Modular Notebooks
```python
# notebook1: Load data
%run /Shared/utils/load_data

# notebook2: Transform
%run /Shared/utils/transformations

# Main notebook
%run /Shared/etl/extract
%run /Shared/etl/transform
%run /Shared/etl/load
```

---

## Learning Resources

### Official Documentation
- [Databricks Documentation](https://docs.databricks.com/)
- [Delta Lake Guide](https://docs.delta.io/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)

### Certifications
- **Databricks Certified Associate Developer for Apache Spark**
- **Databricks Certified Professional Data Engineer**
- **Databricks Certified Machine Learning Professional**

### Practice Projects

#### Project 1: Data Pipeline
Build an ETL pipeline:
1. Ingest data from multiple sources
2. Apply transformations and data quality checks
3. Write to Delta Lake with partitioning
4. Schedule as a job

#### Project 2: ML Model Deployment
Create an ML workflow:
1. Train model with MLflow tracking
2. Register model in Model Registry
3. Create batch scoring job
4. Deploy as REST API (optional)

#### Project 3: Analytics Dashboard
Build a SQL dashboard:
1. Create Delta tables from various sources
2. Write SQL queries for metrics
3. Create visualizations
4. Schedule refresh

---

## Quick Reference

### Common Commands
```python
# Display DataFrame
display(df)

# Show schema
df.printSchema()

# Count
df.count()

# File operations
dbutils.fs.ls("/path")
dbutils.fs.cp("/source", "/dest")

# SQL query
spark.sql("SELECT * FROM table")

# Write Delta
df.write.format("delta").save("/path")

# Read Delta
spark.read.format("delta").load("/path")

# MLflow
mlflow.start_run()
mlflow.log_param()
mlflow.log_metric()
mlflow.end_run()
```

### Keyboard Shortcuts
- **Shift+Enter**: Run cell
- **Ctrl+Enter**: Run cell and stay
- **Esc+A**: Insert cell above
- **Esc+B**: Insert cell below
- **Esc+DD**: Delete cell

---

**Happy Learning on Databricks! 🚀**
