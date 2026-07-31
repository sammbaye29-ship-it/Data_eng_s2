from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta
import logging
import os
import requests
import sqlite3
import pandas as pd
from dotenv import load_dotenv
load_dotenv
API_KEY = os.getenv("API_KEY")

logging.basicConfig(level=logging.INFO)

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id = "weather",
    default_args= default_args,
    description= "ETL pipeline",
    schedule= "@daily",
    start_date= datetime(2026, 7, 31)
) as dag:


    @task
    def extract():
        villes = ["Dakar", "Libreville", "Abidjan", "Lagos", "Accra"]
        weather_data = []

        for cities in villes:
            try :
                city_url = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={CLE_API}"
                response = requests.get(city_url)
                weather_data.append(response.json())

                logging.info(f"donnes collectées")
            except requests.exceptions.RequestException as e:

                logging.error(f"Erreur pour {cities}: {e}")

        return weather_data

    @task
    def transform():

