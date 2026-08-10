import requests
from pyspark.sql.functions import col, when, round, desc, lit
from datetime import datetime

# ============================================
# POE2 Divine Profit Pipeline
# Fetches currency data from poe.ninja API
# Processes through medallion architecture
# Outputs profit recommendations
# ============================================

def fetch_currency_data(currency_type):
    url = "https://poe.ninja/poe2/api/economy/exchange/current/overview"
    params = {"league": "Runes of Aldur", "type": currency_type}
    headers = {"User-Agent": "POE2-Divine-Profit/1.0"}
    response = requests.get(url, params=params, headers=headers)
    if response.status_code == 200:
        return response.json()
    return None

def run_divine_profit_pipeline():

    print(f"Pipeline started at {datetime.now()}")

    # ============================================
    # EXTRACT
    # ============================================
    print("\n[1/4] Extracting data from poe.ninja...")

    currency_types = ["Currency", "Fragments", "Essences", "Runes"]
    all_currencies = []

    for ctype in currency_types:
        print(f"Fetching {ctype}...")
        data = fetch_currency_data(ctype)
        if data and "lines" in data:
            lines = data["lines"]
            items = data["core"]["items"]

            item_names = {str(item["id"]): item["name"]
                         for item in items
                         if isinstance(items, list)}

            for c in lines:
                currency_id = str(c.get("id", ""))
                all_currencies.append({
                    "id": currency_id,
                    "name": item_names.get(currency_id, currency_id),
                    "type": ctype,
                    "primary_value": float(c.get("primaryValue", 0)),
                    "volume": float(c.get("volumePrimaryValue", 0)),
                    "max_volume_currency": str(c.get("maxVolumeCurrency", "")),
                    "max_volume_rate": float(c.get("maxVolumeRate", 0))
                })
            print(f"  Got {len(lines)} {ctype}")

    print(f"\nTotal currencies fetched: {len(all_currencies)}")

    # ============================================
    # BRONZE LAYER
    # ============================================
    print("\n[2/4] Loading Bronze layer...")

    spark.sql("DROP TABLE IF EXISTS poe2_divine_bronze")
    df_bronze = spark.createDataFrame(all_currencies)
    df_bronze.write.format("delta").mode("overwrite") \
        .saveAsTable("poe2_divine_bronze")
    print(f"Bronze saved — {df_bronze.count()} rows")

    # ============================================
    # SILVER LAYER
    # ============================================
    print("\n[3/4] Processing Silver layer...")

    spark.sql("DROP TABLE IF EXISTS poe2_divine_silver")

    df_bronze = spark.sql("SELECT * FROM poe2_divine_bronze")

    # Get divine rate
    divine_rate = df_bronze.filter(col("id") == "chaos") \
        .select("max_volume_rate").first()[0]
    print(f"Divine Rate: 1 Divine = {divine_rate} Chaos")

    df_silver = df_bronze \
        .filter(col("primary_value") > 0) \
        .filter(col("volume") > 0) \
        .withColumn("divine_rate", lit(float(divine_rate))) \
        .withColumn("price_in_chaos",
            round(col("primary_value") * col("divine_rate"), 4)) \
        .withColumn("price_in_divine",
            round(col("primary_value"), 6)) \
        .withColumn("potential_profit_pct",
            round((lit(1.0) / col("primary_value") - lit(1.0)) * 100, 2)) \
        .withColumn("liquidity",
            when(col("volume") > 10000, "very_high")
            .when(col("volume") > 1000, "high")
            .when(col("volume") > 100, "medium")
            .otherwise("low")
        )

    df_silver.write.format("delta").mode("overwrite") \
        .saveAsTable("poe2_divine_silver")
    print(f"Silver saved — {df_silver.count()} rows")

    # ============================================
    # GOLD LAYER
    # ============================================
    print("\n[4/4] Building Gold layer...")

    spark.sql("DROP TABLE IF EXISTS poe2_divine_gold_recommendations")

    df_silver = spark.sql("SELECT * FROM poe2_divine_silver")

    df_gold = df_silver \
        .filter(col("volume") > 10) \
        .filter(col("primary_value") > 0) \
        .withColumn("divines_needed",
            round(lit(1.0) / col("price_in_divine"), 2)) \
        .withColumn("chaos_profit_per_flip",
            round(col("price_in_chaos") * 0.1, 4)) \
        .withColumn("profit_tier",
            when(
                (col("potential_profit_pct") > 20) &
                (col("volume") > 100), "HOT"
            )
            .when(
                (col("potential_profit_pct") > 10) &
                (col("volume") > 50), "GOOD"
            )
            .when(
                (col("potential_profit_pct") > 5) &
                (col("volume") > 10), "OK"
            )
            .otherwise("SKIP")
        ) \
        .filter(col("profit_tier") != "SKIP") \
        .select(
            "name", "type", "price_in_chaos",
            "price_in_divine", "divines_needed",
            "volume", "liquidity",
            "potential_profit_pct",
            "chaos_profit_per_flip",
            "profit_tier"
        ) \
        .orderBy(desc("potential_profit_pct"))

    df_gold.write.format("delta").mode("overwrite") \
        .saveAsTable("poe2_divine_gold_recommendations")

    # ============================================
    # FINAL RECOMMENDATIONS
    # ============================================
    print("\n" + "=" * 60)
    print("POE2 DIVINE PROFIT RECOMMENDATIONS")
    print("=" * 60)
    print(f"Divine Rate: 1 Divine = {divine_rate} Chaos")
    print(f"Total opportunities: {df_gold.count()}")
    print("=" * 60)

    print("\nHOT TRADES:")
    spark.sql("""
        SELECT name, type, price_in_chaos, divines_needed,
               volume, potential_profit_pct
        FROM poe2_divine_gold_recommendations
        WHERE profit_tier = 'HOT'
        ORDER BY volume DESC
    """).show(10, truncate=False)

    print("\nGOOD TRADES:")
    spark.sql("""
        SELECT name, type, price_in_chaos, divines_needed,
               volume, potential_profit_pct
        FROM poe2_divine_gold_recommendations
        WHERE profit_tier = 'GOOD'
        ORDER BY volume DESC
    """).show(10, truncate=False)

    print("\nTOP 5 BY VOLUME:")
    spark.sql("""
        SELECT name, type, price_in_chaos,
               divines_needed, volume, profit_tier
        FROM poe2_divine_gold_recommendations
        ORDER BY volume DESC
        LIMIT 5
    """).show(truncate=False)

    print(f"\nFinished at: {datetime.now()}")
    print("Pipeline complete!")

# Run pipeline
run_divine_profit_pipeline()
