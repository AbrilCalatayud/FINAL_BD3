import requests
from quixstreams import Application
import json
import time

link = "https://api.open-meteo.com/v1/forecast"

parametros = {
        "latitude": -34.6131,
        "longitude": -58.3772,
        "current": ["temperature_2m", "apparent_temperature", "rain", "showers"],
        "timezone": "America/Sao_Paulo",
        "forecast_days": 1
    }

def get_temperatura_tiempo():
    respuesta = requests.get(link, params= parametros)
    return respuesta.json()

try:
    app = Application(broker_address = "localhost:9092")
    productorMeteo = app.get_producer()
    while True:
        temperatura_tiempo = get_temperatura_tiempo()
        print(temperatura_tiempo)
        productorMeteo.produce(
            topic = "Temperatura_Clima_BA",
            value = json.dumps(temperatura_tiempo)
        )
        print("Se produjo un mensaje. Descansando...")
        time.sleep(25)

except KeyboardInterrupt:
    productorMeteo.flush()
    print("Saliendo del programa...")