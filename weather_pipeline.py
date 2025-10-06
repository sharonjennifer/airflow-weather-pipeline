from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import json
import csv
import os

default_args = {
    'owner': 'jennifer',
    'start_date': datetime(2025, 10, 5),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

API_KEY = 'YOUR_API_KEY_HERE'  # Replace with your OpenWeather API key
CITY = 'Boston'
DATA_DIR = '/home/jennifersharon07/airflow/dags/weather_data'

def fetch_weather(**kwargs):
    url = f"http://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    data = response.json()
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(f'{DATA_DIR}/raw_weather.json', 'w') as f:
        json.dump(data, f)
    print(f"Fetched weather data for {CITY}")
    return f'{DATA_DIR}/raw_weather.json'

def process_weather(**kwargs):
    with open(f'{DATA_DIR}/raw_weather.json', 'r') as f:
        data = json.load(f)
    processed = {
        'city': data['name'],
        'temperature': data['main']['temp'],
        'feels_like': data['main']['feels_like'],
        'humidity': data['main']['humidity'],
        'pressure': data['main']['pressure'],
        'weather': data['weather'][0]['description'],
        'wind_speed': data['wind']['speed'],
        'timestamp': datetime.now().isoformat()
    }
    with open(f'{DATA_DIR}/processed_weather.json', 'w') as f:
        json.dump(processed, f)
    print(f"Processed weather data: {processed}")
    return f'{DATA_DIR}/processed_weather.json'

def calculate_stats(**kwargs):
    with open(f'{DATA_DIR}/processed_weather.json', 'r') as f:
        data = json.load(f)
    temp_fahrenheit = (data['temperature'] * 9/5) + 32
    heat_index = data['temperature'] + (0.5 * data['humidity'] / 100)
    stats = {
        'temperature_celsius': data['temperature'],
        'temperature_fahrenheit': round(temp_fahrenheit, 2),
        'heat_index': round(heat_index, 2),
        'humidity_level': 'High' if data['humidity'] > 70 else 'Normal' if data['humidity'] > 40 else 'Low',
        'wind_category': 'Strong' if data['wind_speed'] > 10 else 'Moderate' if data['wind_speed'] > 5 else 'Light'
    }
    data['stats'] = stats
    with open(f'{DATA_DIR}/weather_with_stats.json', 'w') as f:
        json.dump(data, f)
    print(f"Calculated stats: {stats}")
    return f'{DATA_DIR}/weather_with_stats.json'

def save_results(**kwargs):
    with open(f'{DATA_DIR}/weather_with_stats.json', 'r') as f:
        data = json.load(f)
    csv_file = f'{DATA_DIR}/weather_report.csv'
    file_exists = os.path.isfile(csv_file)
    with open(csv_file, 'a', newline='') as f:
        fieldnames = ['timestamp', 'city', 'temperature', 'feels_like', 'humidity', 
                     'pressure', 'weather', 'wind_speed', 'temp_fahrenheit', 'heat_index']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        row = {
            'timestamp': data['timestamp'],
            'city': data['city'],
            'temperature': data['temperature'],
            'feels_like': data['feels_like'],
            'humidity': data['humidity'],
            'pressure': data['pressure'],
            'weather': data['weather'],
            'wind_speed': data['wind_speed'],
            'temp_fahrenheit': data['stats']['temperature_fahrenheit'],
            'heat_index': data['stats']['heat_index']
        }
        writer.writerow(row)
    print(f"Saved results to {csv_file}")
    return csv_file

with DAG(
    'weather_pipeline',
    default_args=default_args,
    description='Pipeline to fetch and analyze weather data',
    schedule=None,
    catchup=False,
    tags=['weather', 'custom'],
) as dag:
    
    fetch_task = PythonOperator(task_id='fetch_weather', python_callable=fetch_weather)
    process_task = PythonOperator(task_id='process_weather', python_callable=process_weather)
    stats_task = PythonOperator(task_id='calculate_stats', python_callable=calculate_stats)
    save_task = PythonOperator(task_id='save_results', python_callable=save_results)
    
    fetch_task >> process_task >> stats_task >> save_task