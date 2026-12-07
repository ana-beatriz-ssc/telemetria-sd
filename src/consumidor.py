#!/usr/bin/env python3
"""
CONSUMIDOR (SERVIDOR/WORKER) - Sistema de Telemetria de Sensores
================================================================
Recebe e processa mensagens da fila do RabbitMQ.

Mecanismos demonstrados:
  - Consumo de mensagens com ACK manual (tolerância a falhas)
  - Filas duráveis (mensagens sobrevivem a reinícios)
  - Prefetch (QoS) para distribuição justa entre workers
  - Reconexão automática em caso de falha
"""

import pika
import json
import sys
import time
from datetime import datetime

try:
    from colorama import init, Fore, Style
    init(autoreset=True)
except ImportError:
    class Fore:
        GREEN = YELLOW = RED = CYAN = MAGENTA = BLUE = RESET = ""
    class Style:
        BRIGHT = RESET_ALL = ""

import config
from config import (
    EXCHANGE_NAME, EXCHANGE_TYPE,
    QUEUE_GERAL, ROUTING_KEY_ALL,
)


def conectar_rabbitmq():
    """Estabelece conexão com o RabbitMQ."""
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

    # Declara o exchange (idempotente - precisa ser idêntico ao do produtor)
    canal.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )

    return conexao, canal


def configurar_fila(canal, nome_fila, routing_key):
    """
    Configura fila durável com binding ao exchange.
    
    Filas duráveis + mensagens persistentes = tolerância a falhas.
    Se o consumidor cair, as mensagens ficam retidas na fila até
    que ele volte ou outro consumidor assuma.
    """
    # Fila durável: sobrevive a reinícios do RabbitMQ
    canal.queue_declare(queue=nome_fila, durable=True)

    # Liga a fila ao exchange com a routing key
    canal.queue_bind(
        exchange=EXCHANGE_NAME,
        queue=nome_fila,
        routing_key=routing_key,
    )

    # QoS: só entrega 1 mensagem por vez a cada worker
    # Isso garante distribuição justa (round-robin) entre múltiplos consumidores
    canal.basic_qos(prefetch_count=1)

    return nome_fila


def processar_mensagem(canal, metodo, propriedades, corpo):
    """
    Callback executado a cada mensagem recebida.
    
    Usa ACK MANUAL: a mensagem só é removida da fila DEPOIS que
    o processamento termina com sucesso. Se o consumidor cair antes
    de enviar o ACK, o RabbitMQ reenvia a mensagem para outro worker.
    """
    try:
        mensagem = json.loads(corpo.decode("utf-8"))
        tipo = mensagem.get("tipo", "desconhecido")
        sensor_id = mensagem.get("sensor_id", "???")
        timestamp = mensagem.get("timestamp", "")

        if tipo == "temperatura":
            valor = mensagem.get("valor", 0)
            unidade = mensagem.get("unidade", "")
            cor = Fore.GREEN if valor < 35 else Fore.YELLOW if valor < 40 else Fore.RED
            print(
                f"{cor}[TEMP]  {sensor_id} → {valor}{unidade} "
                f"| key={metodo.routing_key} | {timestamp}"
            )
        elif tipo == "alerta":
            severidade = mensagem.get("severidade", "???")
            codigo = mensagem.get("codigo", "???")
            msg = mensagem.get("mensagem", "")
            cores_sev = {
                "baixa": Fore.YELLOW,
                "media": Fore.YELLOW,
                "alta": Fore.RED,
                "critica": Fore.RED + Style.BRIGHT,
            }
            cor = cores_sev.get(severidade, Fore.MAGENTA)
            print(
                f"{cor}[ALERT] {sensor_id} → [{severidade.upper()}] "
                f"{codigo}: {msg} | {timestamp}"
            )
        else:
            print(f"{Fore.BLUE}[INFO]  {sensor_id} → {mensagem}")

        # Simula um pequeno tempo de processamento
        time.sleep(0.5)

        # ACK MANUAL: confirma que a mensagem foi processada com sucesso.
        # Só agora o RabbitMQ remove a mensagem da fila.
        canal.basic_ack(delivery_tag=metodo.delivery_tag)

    except json.JSONDecodeError:
        print(f"{Fore.RED}[ERRO] Mensagem com formato inválido: {corpo}")
        # Rejeita a mensagem sem reenviar (não adianta reprocessar JSON inválido)
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=False)
    except Exception as e:
        print(f"{Fore.RED}[ERRO] Falha ao processar: {e}")
        # Rejeita e reenvia para a fila (outro worker pode tentar)
        canal.basic_nack(delivery_tag=metodo.delivery_tag, requeue=True)


def main():
    # Permite passar --host IP para conectar a um RabbitMQ remoto
    # Argumentos posicionais: nome_worker e tipo_fila
    import argparse
    parser = argparse.ArgumentParser(description="Consumidor de telemetria")
    parser.add_argument("nome", nargs="?", default="Worker-1", help="Nome do worker")
    parser.add_argument("fila", nargs="?", default="geral", help="Tipo de fila: geral, temperatura, alertas")
    parser.add_argument("--host", default=None, help="IP do RabbitMQ (ex: 192.168.1.10)")
    args = parser.parse_args()
    if args.host:
        config.RABBITMQ_HOST = args.host

    nome_worker = args.nome
    tipo_fila = args.fila

    filas = {
        "geral":       ("fila_geral",       "sensor.#"),
        "temperatura": ("fila_temperatura",  "sensor.temperatura"),
        "alertas":     ("fila_alertas",      "sensor.alerta"),
    }

    nome_fila, routing_key = filas.get(tipo_fila, filas["geral"])

    print(f"{Fore.CYAN}{Style.BRIGHT}")
    print("=" * 60)
    print(f"  CONSUMIDOR [{nome_worker}]")
    print(f"  Fila: {nome_fila} | Padrão: {routing_key}")
    print("=" * 60)
    print(f"{Style.RESET_ALL}")

    while True:
        try:
            conexao, canal = conectar_rabbitmq()
            print(f"{Fore.GREEN}[✓] {nome_worker} conectado ao RabbitMQ")

            configurar_fila(canal, nome_fila, routing_key)
            print(f"{Fore.GREEN}[✓] Fila '{nome_fila}' configurada (durável)")
            print(f"{Fore.YELLOW}[→] Aguardando mensagens... (Ctrl+C para parar)\n")

            # Inicia o consumo com ACK manual (auto_ack=False)
            canal.basic_consume(
                queue=nome_fila,
                on_message_callback=processar_mensagem,
                auto_ack=False,  # ACK manual - essencial para tolerância a falhas
            )

            canal.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print(f"{Fore.RED}[✗] Conexão perdida. Reconectando em 5 segundos...")
            time.sleep(5)
        except KeyboardInterrupt:
            print(f"\n{Fore.YELLOW}[!] {nome_worker} encerrado pelo usuário.")
            if conexao and not conexao.is_closed:
                conexao.close()
            break


if __name__ == "__main__":
    main()
