from pathlib import Path
import pandas as pd
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "outputs"
CHARTS = OUTPUT / "charts"

CHARTS.mkdir(exist_ok=True)

# 1. Load cleaned data
df = pd.read_parquet(OUTPUT / "cleaned_co2.parquet")

# 2. Latest CO2 emissions by country
latest = pd.read_parquet(OUTPUT / "latest_country_co2.parquet")

top10 = latest.sort_values(
    "co2", ascending=False
).head(10)

plt.figure(figsize=(10, 6))
plt.bar(top10["country"], top10["co2"])
plt.title("Top 10 Countries by Latest CO2 Emissions")
plt.xlabel("Country")
plt.ylabel("CO2 emissions (million tonnes)")
plt.xticks(rotation=45, ha="right")
plt.tight_layout()
plt.savefig(CHARTS / "top10_co2.png", dpi=300)
plt.close()

# 3. World CO2 emissions trend
world = pd.read_parquet(OUTPUT / "world_co2_trend.parquet")

plt.figure(figsize=(10, 6))
plt.plot(world["year"], world["co2"])
plt.title("World CO2 Emissions Over Time")
plt.xlabel("Year")
plt.ylabel("CO2 emissions (million tonnes)")
plt.tight_layout()
plt.savefig(CHARTS / "world_co2_trend.png", dpi=300)
plt.close()

# 4. CO2 emissions distribution
plt.figure(figsize=(10, 6))
plt.hist(df["co2"], bins=30)
plt.title("Distribution of CO2 Emissions")
plt.xlabel("CO2 emissions (million tonnes)")
plt.ylabel("Number of records")
plt.tight_layout()
plt.savefig(CHARTS / "co2_distribution.png", dpi=300)
plt.close()

print("Analysis completed successfully!")
print("Total cleaned records:", len(df))
print("\nTop 10 countries:")
print(top10[["country", "year", "co2"]].to_string(index=False))
print("\nCharts saved in:", CHARTS)