#!/usr/bin/env python3
"""
PRODUTOR (CLIENTE) - Sistema de Telemetria de Sensores
======================================================
Simula sensores que enviam leituras de temperatura e alertas
para o RabbitMQ usando comunicação assíncrona (publish-subscribe).

Mecanismos demonstrados:
  - Comunicação assíncrona (o produtor não espera resposta)
  - Exchange do tipo 'topic' com routing keys
  - Mensagens persistentes (delivery_mode=2)
"""

import pika
import json
import time
import random
import sys
from datetime import datetime

try:
    from colorama import init, Fore, Style
    init(autoreset=True)
except ImportError:
    # Fallback se colorama não estiver instalado
    class Fore:
        GREEN = YELLOW = RED = CYAN = MAGENTA = RESET = ""
    class Style:
        BRIGHT = RESET_ALL = ""

import config
from config import (
    EXCHANGE_NAME, EXCHANGE_TYPE,
    ROUTING_KEY_TEMP, ROUTING_KEY_ALERTA,
    DELIVERY_MODE_PERSISTENT,
)


def conectar_rabbitmq():
    """Estabelece conexão com o RabbitMQ com credenciais."""
    credenciais = pika.PlainCredentials(config.RABBITMQ_USER, config.RABBITMQ_PASS)
    parametros = pika.ConnectionParameters(
        host=config.RABBITMQ_HOST,
        port=config.RABBITMQ_PORT,
        credentials=credenciais,
        heartbeat=600,
        blocked_connection_timeout=300,
    )
    conexao = pika.BlockingConnection(parametros)
    canal = conexao.channel()

    # Declara o exchange do tipo 'topic' (idempotente)
    canal.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,  # Exchange sobrevive a reinícios do broker
    )

    return conexao, canal


def gerar_leitura_temperatura(sensor_id):
    """Gera uma leitura simulada de temperatura."""
    temperatura = round(random.uniform(15.0, 45.0), 1)
    return {
        "sensor_id": sensor_id,
        "tipo": "temperatura",
        "valor": temperatura,
        "unidade": "°C",
        "timestamp": datetime.now().isoformat(),
    }


def gerar_alerta(sensor_id):
    """Gera um alerta simulado de sensor."""
    alertas_possiveis = [
        {"codigo": "TEMP_CRITICA", "mensagem": "Temperatura acima do limite seguro!"},
        {"codigo": "SENSOR_OFFLINE", "mensagem": "Sensor perdeu conectividade."},
        {"codigo": "BATERIA_BAIXA", "mensagem": "Nível de bateria abaixo de 10%."},
        {"codigo": "LEITURA_ANOMALA", "mensagem": "Leitura fora do padrão detectada."},
    ]
    alerta = random.choice(alertas_possiveis)
    return {
        "sensor_id": sensor_id,
        "tipo": "alerta",
        "codigo": alerta["codigo"],
        "mensagem": alerta["mensagem"],
        "severidade": random.choice(["baixa", "media", "alta", "critica"]),
        "timestamp": datetime.now().isoformat(),
    }


def publicar_mensagem(canal, routing_key, mensagem):
    """Publica uma mensagem no exchange com persistência."""
    corpo = json.dumps(mensagem, ensure_ascii=False)
    canal.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key=routing_key,
        body=corpo.encode("utf-8"),
        properties=pika.BasicProperties(
            delivery_mode=DELIVERY_MODE_PERSISTENT,  # Mensagem persistente
            content_type="application/json",
        ),
    )


def main():
    # Permite passar --host IP para conectar a um RabbitMQ remoto
    import argparse
    parser = argparse.ArgumentParser(description="Produtor de telemetria")
    parser.add_argument("--host", default=None, help="IP do RabbitMQ (ex: 192.168.1.10)")
    args = parser.parse_args()
    if args.host:
        config.RABBITMQ_HOST = args.host

    print(f"{Fore.CYAN}{Style.BRIGHT}")
    print("=" * 60)
    print("  PRODUTOR - Sistema de Telemetria de Sensores")
    print("  Comunicação Assíncrona com RabbitMQ")
    print("=" * 60)
    print(f"{Style.RESET_ALL}")

    try:
        conexao, canal = conectar_rabbitmq()
        print(f"{Fore.GREEN}[✓] Conectado ao RabbitMQ em {config.RABBITMQ_HOST}:{config.RABBITMQ_PORT}")
    except pika.exceptions.AMQPConnectionError as e:
        print(f"{Fore.RED}[✗] Falha ao conectar ao RabbitMQ: {e}")
        print(f"{Fore.YELLOW}    Verifique se o RabbitMQ está rodando (docker-compose up -d)")
        sys.exit(1)

    sensor_ids = ["SENSOR-01", "SENSOR-02", "SENSOR-03"]
    contador = 0

    print(f"{Fore.YELLOW}[→] Enviando leituras a cada 2 segundos... (Ctrl+C para parar)\n")

    try:
        while True:
            contador += 1
            sensor_id = random.choice(sensor_ids)

            # 70% de chance de leitura normal, 30% de alerta
            if random.random() < 0.7:
                mensagem = gerar_leitura_temperatura(sensor_id)
                routing_key = ROUTING_KEY_TEMP
                cor = Fore.GREEN
                tipo_msg = "TEMPERATURA"
            else:
                mensagem = gerar_alerta(sensor_id)
                routing_key = ROUTING_KEY_ALERTA
                cor = Fore.RED
                tipo_msg = "ALERTA"

            publicar_mensagem(canal, routing_key, mensagem)

            print(
                f"{cor}[{contador:04d}] {tipo_msg} | "
                f"{sensor_id} | "
                f"key={routing_key} | "
                f"{json.dumps(mensagem, ensure_ascii=False)}"
            )

            time.sleep(2)

    except KeyboardInterrupt:
        print(f"\n{Fore.YELLOW}[!] Produtor encerrado pelo usuário.")
        print(f"{Fore.CYAN}    Total de mensagens enviadas: {contador}")
    finally:
        if conexao and not conexao.is_closed:
            conexao.close()
            print(f"{Fore.GREEN}[✓] Conexão encerrada com sucesso.")


if __name__ == "__main__":
    main()
