# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "f27d086e-be7b-4e40-8e62-ea4d210b4538",
# META       "default_lakehouse_name": "lh_oyster_path",
# META       "default_lakehouse_workspace_id": "5e32bf37-c2be-4676-94c7-97213238ed30",
# META       "known_lakehouses": [
# META         {
# META           "id": "f27d086e-be7b-4e40-8e62-ea4d210b4538"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Transaction Amount Prediction with Microsoft Fabric AutoML
# 
# **Hands-on demo:** supervised machine learning regression using the transaction ledger CSV.
# 
# **Goal:** predict a transaction's amount from account and time-related features. This is an introductory regression exercise, **not a fraud-detection model**: the source data has no fraud label.
# 
# **Before you start:** upload `Transaction_Ledger_20261123T204619.csv` to the `Files` area of your attached Fabric Lakehouse. If your file has a different name or folder, update the path in the loading cell.

# MARKDOWN ********************

# ### Cell 1 — Load the source CSV
# 
# Read the uploaded transaction file from the attached Lakehouse into a Spark DataFrame. The path below assumes the CSV is directly under `Files`.

# CELL ********************

from pyspark.sql import functions as F

CSV_PATH = "Files/oyster/landing_raw/20261127102127/Transaction_Ledger_20261127102127_core.csv"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(CSV_PATH)
)

display(df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 2 — Inspect the schema and dataset size
# 
# Check the inferred column types and confirm how many records and columns were loaded.

# CELL ********************

df.printSchema()

print("Number of records:", df.count())
print("Number of columns:", len(df.columns))
print("Columns:", df.columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 3 — Explore summary statistics
# 
# Review the numeric columns and inspect the transaction amount distribution before preparing model inputs.

# CELL ********************

display(df.describe())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 4 — Convert the small demo dataset to Pandas
# 
# This dataset is small enough for a single-node demonstration. For larger datasets, keep processing distributed in Spark instead of converting the full dataset to Pandas.

# CELL ********************

import pandas as pd
import numpy as np

pdf = df.toPandas()

print("Shape:", pdf.shape)
display(pdf.head())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 5 — Check data quality
# 
# Check missing values and duplicate transaction identifiers. These checks help identify obvious source-data problems before training.

# CELL ********************

print("Missing values:")
display(pdf.isna().sum().to_frame("missing_count"))

if "TransactionID" in pdf.columns:
    print(
        "Duplicate transaction IDs:",
        pdf["TransactionID"].duplicated().sum()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 6 — Parse timestamps and clean required fields
# 
# Convert `Timestamp` into a datetime column and remove rows missing any field required by this exercise. Also remove duplicate transaction IDs when that column is present.

# CELL ********************

required_columns = ["AccountID", "Amount", "Timestamp"]
missing_columns = [c for c in required_columns if c not in pdf.columns]

if missing_columns:
    raise ValueError(f"Missing expected columns: {missing_columns}")

pdf["Timestamp"] = pd.to_datetime(pdf["Timestamp"], errors="coerce")
pdf["Amount"] = pd.to_numeric(pdf["Amount"], errors="coerce")

pdf = pdf.dropna(subset=required_columns).copy()

if "TransactionID" in pdf.columns:
    pdf = pdf.drop_duplicates(subset=["TransactionID"]).copy()

print("Rows after cleaning:", len(pdf))
display(pdf.head())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 7 — Create time-based features
# 
# Extract hour, day of week, day of month, and a weekend flag from the transaction timestamp. These derived columns are the time-related features the model will use.

# CELL ********************

pdf["Hour"] = pdf["Timestamp"].dt.hour
pdf["DayOfWeek"] = pdf["Timestamp"].dt.dayofweek  # Monday=0, Sunday=6
pdf["DayOfMonth"] = pdf["Timestamp"].dt.day
pdf["IsWeekend"] = (pdf["DayOfWeek"] >= 5).astype(int)

display(
    pdf[["AccountID", "Timestamp", "Hour", "DayOfWeek",
         "DayOfMonth", "IsWeekend", "Amount"]].head()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 8 — Sort transactions and split chronologically
# 
# Use the earliest 80% of transactions for training and the latest 20% for testing. A chronological split is more appropriate for time-dependent transaction data than randomly mixing past and future records.

# CELL ********************

pdf = pdf.sort_values("Timestamp").reset_index(drop=True)

split_idx = int(len(pdf) * 0.8)
train_pdf = pdf.iloc[:split_idx].copy()
test_pdf = pdf.iloc[split_idx:].copy()

print("Training rows:", len(train_pdf))
print("Testing rows:", len(test_pdf))
print("Training period:", train_pdf["Timestamp"].min(), "to", train_pdf["Timestamp"].max())
print("Testing period:", test_pdf["Timestamp"].min(), "to", test_pdf["Timestamp"].max())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 9 — Define features and target, then encode AccountID
# 
# The target (`y`) is `Amount`. The model features (`X`) are account identity and transaction timing. One-hot encoding treats `AccountID` as a category rather than as a numeric quantity. The test data is aligned to the training columns so unseen accounts do not break prediction.

# CELL ********************

feature_columns = [
    "AccountID",
    "Hour",
    "DayOfWeek",
    "DayOfMonth",
    "IsWeekend"
]

# Treat account identifiers as categories, not numeric measurements.
train_pdf["AccountID"] = train_pdf["AccountID"].astype(str)
test_pdf["AccountID"] = test_pdf["AccountID"].astype(str)

X_train = pd.get_dummies(
    train_pdf[feature_columns],
    columns=["AccountID"],
    dtype=int
)

X_test = pd.get_dummies(
    test_pdf[feature_columns],
    columns=["AccountID"],
    dtype=int
)

# Match test columns to training columns; unseen account categories become all-zero columns.
X_test = X_test.reindex(columns=X_train.columns, fill_value=0)

y_train = train_pdf["Amount"].astype(float)
y_test = test_pdf["Amount"].astype(float)

print("Training features:", X_train.shape)
print("Testing features:", X_test.shape)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 10 — Install FLAML only if it is not available
# 
# Fabric environments may already include FLAML. Run this optional installation cell only if the import in the next cell fails. A session restart may be required after installation.

# CELL ********************

# Optional:
# %pip install "flaml[automl]"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 11 — Configure the AutoML regression experiment
# 
# Import FLAML and configure a short search. The 60-second time budget is intended for a classroom demo, not production model selection. MAE is used because it is easy to interpret in the transaction amount's units.

# CELL ********************

from flaml import AutoML

automl = AutoML()

settings = {
    "time_budget": 60,
    "task": "regression",
    "metric": "mae",
    "seed": 42
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 12 — Train the model with AutoML
# 
# Run the AutoML search using only the training period. FLAML tries candidate estimators and configurations and selects the best one according to its validation metric and time budget.

# CELL ********************

automl.fit(
    X_train=X_train,
    y_train=y_train,
    **settings
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 13 — Inspect the selected estimator and configuration
# 
# Review which estimator and hyperparameters AutoML selected. `best_loss` is the best validation loss found during the AutoML search; it is not the final test-set score.

# CELL ********************

print("Best estimator:", automl.best_estimator)
print("Best configuration:", automl.best_config)
print("Best validation loss:", automl.best_loss)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 14 — Generate predictions for the held-out test period
# 
# Use the trained model to predict amounts for the later transactions that were not used during training.

# CELL ********************

predictions = automl.predict(X_test)

print("Number of predictions:", len(predictions))
print("First 10 predictions:", predictions[:10])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 15 — Evaluate the model on the test period
# 
# Calculate MAE, RMSE, and R². These metrics describe different aspects of regression performance; no single metric should be interpreted without considering the business context and target distribution.

# CELL ********************

from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

mae = mean_absolute_error(y_test, predictions)
rmse = np.sqrt(mean_squared_error(y_test, predictions))
r2 = r2_score(y_test, predictions)

print(f"Test MAE:  {mae:.2f}")
print(f"Test RMSE: {rmse:.2f}")
print(f"Test R²:   {r2:.4f}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 16 — Compare against a simple baseline
# 
# Compare AutoML with a naive baseline that predicts the median amount from the training period for every test transaction. The AutoML model should be judged against this simple benchmark, not only by its own metric values.

# CELL ********************

baseline_predictions = np.repeat(y_train.median(), len(y_test))
baseline_mae = mean_absolute_error(y_test, baseline_predictions)

print(f"Baseline MAE: {baseline_mae:.2f}")
print(f"AutoML MAE:   {mae:.2f}")
print("AutoML improves on baseline:", mae < baseline_mae)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 17 — Inspect actual versus predicted amounts
# 
# Create a small comparison table with actual amounts, predictions, and signed errors. Look for large misses and systematic under- or over-prediction.

# CELL ********************

results = pd.DataFrame({
    "Actual": y_test.to_numpy(),
    "Predicted": predictions
})

results["Error"] = results["Actual"] - results["Predicted"]
results["AbsoluteError"] = results["Error"].abs()

display(results.head(20))
display(results.sort_values("AbsoluteError", ascending=False).head(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 18 — Prepare one new transaction for inference
# 
# Create a hypothetical transaction. The example account and timestamp are illustrative; replace them with a realistic scenario if desired. The amount is intentionally omitted because it is the value we want the model to predict.

# CELL ********************

new_transaction = pd.DataFrame({
    "AccountID": ["2001"],
    "Timestamp": ["2026-11-10 17:30:00"]
})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 19 — Apply the same feature engineering to the new transaction
# 
# Inference data must go through the same transformations as training data. This cell derives the time features and one-hot encodes the account identifier.

# CELL ********************

new_transaction["Timestamp"] = pd.to_datetime(new_transaction["Timestamp"])
new_transaction["Hour"] = new_transaction["Timestamp"].dt.hour
new_transaction["DayOfWeek"] = new_transaction["Timestamp"].dt.dayofweek
new_transaction["DayOfMonth"] = new_transaction["Timestamp"].dt.day
new_transaction["IsWeekend"] = (new_transaction["DayOfWeek"] >= 5).astype(int)

new_X = pd.get_dummies(
    new_transaction[feature_columns],
    columns=["AccountID"],
    dtype=int
)

new_X = new_X.reindex(columns=X_train.columns, fill_value=0)

display(new_X)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Cell 20 — Generate the new transaction amount prediction
# 
# Call the trained model to perform inference. This uses the existing model; it does not retrain it.

# CELL ********************

new_prediction = automl.predict(new_X)

print("Predicted transaction amount:", round(float(new_prediction[0]), 2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Discussion and limitations
# 
# - This exercise demonstrates **regression**, not fraud classification. The source CSV has no fraud/legitimate label.
# - The dataset covers a short period, so the results should not be treated as production-quality evidence.
# - Account identifiers may encourage memorization. Compare a model with and without `AccountID` as an additional exercise.
# - The model uses only account and time features. Additional information such as merchant, channel, transaction type, and historical aggregates could improve usefulness if available and valid at prediction time.
# - Monitor data drift and model performance after deployment; retrain only when justified by evidence.
# - For a real deployment, track experiments and model versions with MLflow, and make predictions available through a governed data pipeline.
