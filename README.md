# Airflow Weather Data Pipeline

A custom Apache Airflow DAG that demonstrates workflow orchestration by fetching, processing, and analyzing real-time weather data.

## Project Overview

This pipeline integrates with the OpenWeatherMap API to collect current weather information for Boston, processes the raw data, calculates statistical metrics, and exports results to CSV format. The project showcases core Airflow concepts including task dependencies, data flow between tasks, and automated workflow execution.

## DAG Structure

The pipeline consists of 4 sequential tasks:

1. **fetch_weather** - Makes API call to OpenWeatherMap and saves raw JSON response
2. **process_weather** - Extracts relevant fields and structures the data
3. **calculate_stats** - Computes temperature conversions (Celsius to Fahrenheit), heat index, and categorizes humidity/wind levels
4. **save_results** - Appends processed data with statistics to a CSV file

**Task Dependencies:** `fetch_weather >> process_weather >> calculate_stats >> save_results`

## Setup Instructions

1. Sign up for a free API key at https://openweathermap.org/api
2. Replace `YOUR_API_KEY_HERE` on line 18 of `weather_pipeline.py` with your actual API key
3. Place the file in your Airflow `dags` folder
4. Wait 30-60 seconds for Airflow to detect the new DAG
5. Toggle the DAG to "ON" in the Airflow UI
6. Click the "Trigger" button to execute manually

## Airflow Concepts Demonstrated

- **PythonOperator**: All tasks use PythonOperator to execute Python functions
- **Task Dependencies**: Clear linear workflow using the `>>` operator
- **Data Persistence**: Results saved to files between tasks rather than using XCom
- **Error Handling**: Configured with retry logic (1 retry, 5-minute delay)
- **Manual Triggering**: Schedule set to `None` for on-demand execution

## Output

The pipeline generates:
- `raw_weather.json` - Raw API response
- `processed_weather.json` - Cleaned and structured data
- `weather_with_stats.json` - Data with calculated statistics
- `weather_report.csv` - Final output with all metrics

## Technologies

- Apache Airflow
- Python 3
- OpenWeatherMap API
- JSON and CSV data formats
