# Global CO2 Emissions – Big Data Pipeline

## Project Overview
This project analyses global CO2 emissions using the Our World in Data dataset.

## Dataset
Source: Our World in Data  
https://github.com/owid/co2-data

## Technologies Used
- Python 3.11
- PySpark 4.0.1
- Pandas 3.1.2
- PyArrow 26.0.1
- Matplotlib 3.11.2
- Java 17

## Project Structure
- `code/` – Python pipeline and analysis scripts
- `data/` – Original dataset
- `logs/` – Pipeline execution logs
- `outputs/` – Cleaned Parquet files and charts

## How to Run

Run the pipeline:

```bash
python code/pipeline.py
```

Run the analysis:

```bash
python code/analysis.py
```

## Outputs
The project generates cleaned data, country-level CO2 results, global CO2 trends and three charts.

## Data Licence
Please refer to the original dataset sources and their respective licences.