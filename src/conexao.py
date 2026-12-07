import pika
import config


def conectar_rabbitmq():
    if config.CLOUDAMQP_URL:
        parametros = pika.URLParameters(config.CLOUDAMQP_URL)
        parametros.heartbeat = 600
        parametros.blocked_connection_timeout = 300
    else:
        credenciais = pika.PlainCredentials(
            config.RABBITMQ_USER, config.RABBITMQ_PASS
        )
        parametros = pika.ConnectionParameters(
            host=config.RABBITMQ_HOST,
            port=config.RABBITMQ_PORT,
            credentials=credenciais,
            heartbeat=600,
            blocked_connection_timeout=300,
        )

    conexao = pika.BlockingConnection(parametros)
    canal = conexao.channel()

    canal.exchange_declare(
        exchange=config.EXCHANGE_NAME,
        exchange_type=config.EXCHANGE_TYPE,
        durable=True,
    )

    return conexao, canal


def get_host_display():
    if config.CLOUDAMQP_URL:
        from urllib.parse import urlparse
        parsed = urlparse(config.CLOUDAMQP_URL)
        return f"{parsed.hostname} (nuvem)"
    return f"{config.RABBITMQ_HOST}:{config.RABBITMQ_PORT}"
