import os

CLOUDAMQP_URL = os.environ.get("CLOUDAMQP_URL", "")

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.environ.get("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "admin")
RABBITMQ_PASS = os.environ.get("RABBITMQ_PASS", "admin")

EXCHANGE_NAME = "telemetria_exchange"
EXCHANGE_TYPE = "topic"
QUEUE_TEMPERATURA = "fila_temperatura"
QUEUE_ALERTAS = "fila_alertas"
QUEUE_GERAL = "fila_geral"

ROUTING_KEY_TEMP = "sensor.temperatura"
ROUTING_KEY_ALERTA = "sensor.alerta"
ROUTING_KEY_ALL = "sensor.#"

DELIVERY_MODE_PERSISTENT = 2
