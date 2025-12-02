from quixstreams import Application
import json
import pymongo
from datetime import datetime

try:
    app = Application(
        broker_address = "localhost:9092",
        consumer_group = "consumidorMeteo",
        auto_offset_reset = "earliest"
    )
    consumidorMeteo = app.get_consumer()
    consumidorMeteo.subscribe(["Temperatura_Clima_BA"])

    cliente = pymongo.MongoClient("mongodb://localhost:27017/")
    baseDeDatos = cliente.BDMeteo
    coleccion = baseDeDatos.ColeccionMeteo

    while True:
        mensaje = consumidorMeteo.poll(1)

        if mensaje is None:
            print("Esperando mensajes...")
        else:
            consumidorMeteo.store_offsets(mensaje)
            consumidorMeteo.commit(mensaje)

            valorMensaje = json.loads(mensaje.value())
            time_stamp1 = valorMensaje['current']['time']
            time_stamp1 = time_stamp1 + ":00-03:00"
            time_stamp2 = datetime.fromisoformat(time_stamp1)

            idMensaje = mensaje.offset()

            #Cambios al JSON
            nuevo_temperatura_tiempo = {
                'ID': idMensaje,
                'fecha_hora': time_stamp2,
                'latitud': valorMensaje['latitude'],
                'longitud': valorMensaje['longitude'],
                'zona_horaria': valorMensaje['timezone_abbreviation'],
                'datos_temperatura': {
                    'temperatura_real': valorMensaje['current']['temperature_2m'],
                    'temperatura_aparente': valorMensaje['current']['apparent_temperature']
                },
                'datos_tiempo': {
                    'lluvia': valorMensaje['current']['rain'],
                    'llovizna': valorMensaje['current']['showers']
                }
            }
            print(nuevo_temperatura_tiempo)

            coleccion.insert_one(nuevo_temperatura_tiempo)
except KeyboardInterrupt:
    consumidorMeteo.close()
    cliente.close()
    print("Terminando el programa")