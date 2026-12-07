#!/usr/bin/env python3
"""
Utilitário para verificar o estado das filas no RabbitMQ.
Mostra quantas mensagens estão pendentes em cada fila.
"""

import pika
import sys

try:
    from colorama import init, Fore, Style
    init(autoreset=True)
except ImportError:
    class Fore:
        GREEN = YELLOW = RED = CYAN = RESET = ""
    class Style:
        BRIGHT = RESET_ALL = ""

import config


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Verificar filas")
    parser.add_argument("--host", default=None, help="IP do RabbitMQ")
    args = parser.parse_args()
    if args.host:
        config.RABBITMQ_HOST = args.host

    try:
        credenciais = pika.PlainCredentials(config.RABBITMQ_USER, config.RABBITMQ_PASS)
        parametros = pika.ConnectionParameters(
            host=config.RABBITMQ_HOST,
            port=config.RABBITMQ_PORT,
            credentials=credenciais,
        )
        conexao = pika.BlockingConnection(parametros)
        canal = conexao.channel()

        print(f"{Fore.CYAN}{Style.BRIGHT}")
        print("=" * 50)
        print("  Estado das Filas no RabbitMQ")
        print("=" * 50)
        print(f"{Style.RESET_ALL}")

        filas = ["fila_geral", "fila_temperatura", "fila_alertas"]

        for nome in filas:
            try:
                resultado = canal.queue_declare(queue=nome, durable=True, passive=True)
                total = resultado.method.message_count
                consumidores = resultado.method.consumer_count

                if total > 0:
                    cor = Fore.YELLOW
                else:
                    cor = Fore.GREEN

                print(
                    f"{cor}  {nome:25s} | "
                    f"Mensagens: {total:5d} | "
                    f"Consumidores ativos: {consumidores}"
                )
            except pika.exceptions.ChannelClosedByBroker:
                print(f"{Fore.RED}  {nome:25s} | Fila não existe ainda")
                canal = conexao.channel()

        conexao.close()
        print()

    except pika.exceptions.AMQPConnectionError:
        print(f"{Fore.RED}[✗] Não foi possível conectar ao RabbitMQ.")
        print(f"{Fore.YELLOW}    Verifique se o RabbitMQ está rodando.")
        sys.exit(1)


if __name__ == "__main__":
    main()
