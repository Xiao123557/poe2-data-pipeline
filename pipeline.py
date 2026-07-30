import requests
from pyspark.sql.functions import col, when, round, desc, count, avg, max, min
from datetime import datetime

def run_poe2_pipeline():
    
    print(f"Pipeline started at {datetime.now()}")
    
    # ============================================
    # EXTRACT — Fetch from poe.ninja API
    # ============================================
    print("\n[1/4] Extracting data from poe.ninja...")
    
    url = "https://poe.ninja/poe2/api/economy/exchange/current/overview"
    params = {"league": "Runes of Aldur", "type": "Currency"}
    headers = {"User-Agent": "POE2-Data-Project/1.0"}
    
    response = requests.get(url, params=params, headers=headers)
    
    if response.status_code != 200:
        print(f"API failed with status {response.status_code}")
        return
    
    currencies = response.json()["lines"]
    print(f"Fetched {len(currencies)} currencies")
    
    # ============================================
    # BRONZE — Raw data
    # ============================================
    print("\n[2/4] Loading Bronze layer...")
    
    def flatten_currency(c):
        return {
            "id": str(c.get("id", "")),
            "primary_value": float(c.get("primaryValue", 0)),
            "volume_primary_value": float(c.get("volumePrimaryValue", 0)),
            "max_volume_currency": str(c.get("maxVolumeCurrency", "")),
            "max_volume_rate": float(c.get("maxVolumeRate", 0))
        }
    
    flat_currencies = [flatten_currency(c) for c in currencies]
    df_bronze = spark.createDataFrame(flat_currencies)
    df_bronze.write.format("delta").mode("overwrite").saveAsTable("poe2_bronze_currency")
    print(f"Bronze saved — {df_bronze.count()} rows")
    
    # ============================================
    # SILVER — Clean and transform
    # ============================================
    print("\n[3/4] Processing Silver layer...")
    
    df_silver = spark.sql("SELECT * FROM poe2_bronze_currency") \
        .filter(col("primary_value") > 0) \
        .filter(col("volume_primary_value") > 0) \
        .withColumn("primary_value", round(col("primary_value"), 4)) \
        .withColumn("max_volume_rate", round(col("max_volume_rate"), 4)) \
        .withColumn("volume_category",
            when(col("volume_primary_value") > 10000, "high")
            .when(col("volume_primary_value") > 1000, "medium")
            .otherwise("low")
        ) \
        .withColumn("value_category",
            when(col("primary_value") > 1, "expensive")
            .when(col("primary_value") > 0.1, "moderate")
            .otherwise("cheap")
        )
    
    df_silver.write.format("delta").mode("overwrite").saveAsTable("poe2_silver_currency")
    print(f"Silver saved — {df_silver.count()} rows")
    
    # ============================================
    # GOLD — Business insights
    # ============================================
    print("\n[4/4] Building Gold layer...")
    
    df_silver = spark.sql("SELECT * FROM poe2_silver_currency")
    
    # Top 10 most traded
    df_top_traded = df_silver \
        .orderBy(desc("volume_primary_value")) \
        .limit(10)
    df_top_traded.write.format("delta").mode("overwrite").saveAsTable("poe2_gold_top_traded")
    
    # Volume summary
    df_volume_summary = df_silver \
        .groupBy("volume_category") \
        .agg(
            count("id").alias("currency_count"),
            avg("primary_value").alias("avg_price"),
            max("volume_primary_value").alias("max_volume")
        ) \
        .withColumn("avg_price", round(col("avg_price"), 4))
    df_volume_summary.write.format("delta").mode("overwrite").saveAsTable("poe2_gold_volume_summary")
    
    # Most expensive
    df_expensive = df_silver \
        .filter(col("value_category") == "expensive") \
        .orderBy(desc("primary_value"))
    df_expensive.write.format("delta").mode("overwrite").saveAsTable("poe2_gold_expensive")
    
    print("Gold saved")
    
    # ============================================
    # FINAL SUMMARY
    # ============================================
    print("\n========== PIPELINE COMPLETE ==========")
    print(f"Finished at: {datetime.now()}")
    print(f"Bronze rows: {df_bronze.count()}")
    print(f"Silver rows: {df_silver.count()}")
    print("\nTop 5 Most Traded Currencies:")
    spark.sql("""
        SELECT id, primary_value, volume_primary_value 
        FROM poe2_gold_top_traded 
        ORDER BY volume_primary_value DESC 
        LIMIT 5
    """).show(truncate=False)
    print("=======================================🎮")

# Run the pipeline
run_poe2_pipeline()
