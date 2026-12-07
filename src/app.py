#!/usr/bin/env python3
"""
APP WEB - Sistema de Telemetria de Sensores
============================================
Interface web com Flask + WebSocket para visualizar
mensagens do RabbitMQ em tempo real.

Uso:
  python app.py                          (padrão: localhost, porta 5000)
  python app.py --role produtor          (só envia mensagens)
  python app.py --role consumidor        (só recebe mensagens)
  python app.py --role monitor           (só observa, não envia nem consome)
  python app.py --nome "Ana Beatriz"     (nome exibido no dashboard)
  python app.py --port 5001              (porta diferente)
"""

import argparse
import json
import random
import threading
import time
from datetime import datetime

import pika
from flask import Flask, render_template, request
from flask_socketio import SocketIO, emit

import config
from conexao import conectar_rabbitmq, get_host_display

app = Flask(__name__)
app.config["SECRET_KEY"] = "telemetria-sd-ufpi-2024"
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

estado = {
    "role": "todos",
    "nome": "Anônimo",
    "produzindo": False,
    "consumindo": False,
    "mensagens_enviadas": 0,
    "mensagens_recebidas": 0,
    "historico": [],
}

MAX_HISTORICO = 50


@app.route("/")
def index():
    return render_template("index.html",
                           nome=estado["nome"],
                           role=estado["role"],
                           host=get_host_display())


@socketio.on("connect")
def ws_connect():
    emit("estado", {
        "nome": estado["nome"],
        "role": estado["role"],
        "produzindo": estado["produzindo"],
        "consumindo": estado["consumindo"],
        "enviadas": estado["mensagens_enviadas"],
        "recebidas": estado["mensagens_recebidas"],
        "historico": estado["historico"],
        "host": get_host_display(),
    })


@socketio.on("iniciar_produtor")
def ws_iniciar_produtor():
    if not estado["produzindo"]:
        estado["produzindo"] = True
        threading.Thread(target=thread_produtor, daemon=True).start()
        emit("log", {"texto": "Produtor iniciado!", "tipo": "sucesso"})


@socketio.on("parar_produtor")
def ws_parar_produtor():
    estado["produzindo"] = False
    emit("log", {"texto": "Produtor parado.", "tipo": "aviso"})


@socketio.on("iniciar_consumidor")
def ws_iniciar_consumidor():
    if not estado["consumindo"]:
        estado["consumindo"] = True
        threading.Thread(target=thread_consumidor, daemon=True).start()
        emit("log", {"texto": "Consumidor iniciado!", "tipo": "sucesso"})


@socketio.on("parar_consumidor")
def ws_parar_consumidor():
    estado["consumindo"] = False
    emit("log", {"texto": "Consumidor parado.", "tipo": "aviso"})


@socketio.on("enviar_mensagem_manual")
def ws_enviar_manual(data):
    try:
        conexao, canal = conectar_rabbitmq()
        tipo = data.get("tipo", "temperatura")
        sensor_id = data.get("sensor_id", "MANUAL-01")

        if tipo == "alerta":
            mensagem = {
                "sensor_id": sensor_id,
                "tipo": "alerta",
                "codigo": data.get("codigo", "ALERTA_MANUAL"),
                "mensagem": data.get("texto", "Alerta enviado manualmente"),
                "severidade": data.get("severidade", "media"),
                "timestamp": datetime.now().isoformat(),
                "origem": estado["nome"],
            }
            routing_key = config.ROUTING_KEY_ALERTA
        else:
            mensagem = {
                "sensor_id": sensor_id,
                "tipo": "temperatura",
                "valor": float(data.get("valor", random.uniform(20, 40))),
                "unidade": "C",
                "timestamp": datetime.now().isoformat(),
                "origem": estado["nome"],
            }
            routing_key = config.ROUTING_KEY_TEMP

        corpo = json.dumps(mensagem, ensure_ascii=False)
        canal.basic_publish(
            exchange=config.EXCHANGE_NAME,
            routing_key=routing_key,
            body=corpo.encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=config.DELIVERY_MODE_PERSISTENT,
                content_type="application/json",
            ),
        )
        conexao.close()
        estado["mensagens_enviadas"] += 1
        adicionar_historico("enviada", routing_key, mensagem)
        emit("log", {"texto": f"Mensagem manual enviada: {sensor_id}", "tipo": "sucesso"})
    except Exception as e:
        emit("log", {"texto": f"Erro ao enviar: {e}", "tipo": "erro"})


def adicionar_historico(direcao, routing_key, mensagem):
    entry = {
        "direcao": direcao,
        "routing_key": routing_key,
        "mensagem": mensagem,
        "hora": datetime.now().strftime("%H:%M:%S"),
    }
    estado["historico"].append(entry)
    if len(estado["historico"]) > MAX_HISTORICO:
        estado["historico"] = estado["historico"][-MAX_HISTORICO:]
    socketio.emit("nova_mensagem", entry)
    socketio.emit("contadores", {
        "enviadas": estado["mensagens_enviadas"],
        "recebidas": estado["mensagens_recebidas"],
    })


def thread_produtor():
    sensor_ids = ["SENSOR-01", "SENSOR-02", "SENSOR-03"]
    try:
        conexao, canal = conectar_rabbitmq()
        socketio.emit("log", {"texto": f"Produtor conectado a {get_host_display()}", "tipo": "sucesso"})
    except Exception as e:
        socketio.emit("log", {"texto": f"Erro de conexão do produtor: {e}", "tipo": "erro"})
        estado["produzindo"] = False
        return

    while estado["produzindo"]:
        try:
            sensor_id = random.choice(sensor_ids)

            if random.random() < 0.7:
                temperatura = round(random.uniform(15.0, 45.0), 1)
                mensagem = {
                    "sensor_id": sensor_id,
                    "tipo": "temperatura",
                    "valor": temperatura,
                    "unidade": "C",
                    "timestamp": datetime.now().isoformat(),
                    "origem": estado["nome"],
                }
                routing_key = config.ROUTING_KEY_TEMP
            else:
                alertas = [
                    {"codigo": "TEMP_CRITICA", "mensagem": "Temperatura acima do limite!"},
                    {"codigo": "SENSOR_OFFLINE", "mensagem": "Sensor perdeu conectividade."},
                    {"codigo": "BATERIA_BAIXA", "mensagem": "Bateria abaixo de 10%."},
                    {"codigo": "LEITURA_ANOMALA", "mensagem": "Leitura fora do padrão."},
                ]
                alerta = random.choice(alertas)
                mensagem = {
                    "sensor_id": sensor_id,
                    "tipo": "alerta",
                    "codigo": alerta["codigo"],
                    "mensagem": alerta["mensagem"],
                    "severidade": random.choice(["baixa", "media", "alta", "critica"]),
                    "timestamp": datetime.now().isoformat(),
                    "origem": estado["nome"],
                }
                routing_key = config.ROUTING_KEY_ALERTA

            corpo = json.dumps(mensagem, ensure_ascii=False)
            canal.basic_publish(
                exchange=config.EXCHANGE_NAME,
                routing_key=routing_key,
                body=corpo.encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=config.DELIVERY_MODE_PERSISTENT,
                    content_type="application/json",
                ),
            )
            estado["mensagens_enviadas"] += 1
            adicionar_historico("enviada", routing_key, mensagem)
            time.sleep(2)

        except Exception as e:
            socketio.emit("log", {"texto": f"Erro no produtor: {e}", "tipo": "erro"})
            time.sleep(5)
            try:
                conexao, canal = conectar_rabbitmq()
            except Exception:
                pass

    try:
        if conexao and not conexao.is_closed:
            conexao.close()
    except Exception:
        pass
    socketio.emit("log", {"texto": "Produtor desconectado.", "tipo": "aviso"})


def thread_consumidor():
    try:
        conexao, canal = conectar_rabbitmq()
        socketio.emit("log", {"texto": f"Consumidor conectado a {get_host_display()}", "tipo": "sucesso"})
    except Exception as e:
        socketio.emit("log", {"texto": f"Erro de conexão do consumidor: {e}", "tipo": "erro"})
        estado["consumindo"] = False
        return

    canal.queue_declare(queue=config.QUEUE_GERAL, durable=True)
    canal.queue_bind(
        exchange=config.EXCHANGE_NAME,
        queue=config.QUEUE_GERAL,
        routing_key=config.ROUTING_KEY_ALL,
    )
    canal.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        if not estado["consumindo"]:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            ch.stop_consuming()
            return

        try:
            mensagem = json.loads(body.decode("utf-8"))
            estado["mensagens_recebidas"] += 1
            adicionar_historico("recebida", method.routing_key, mensagem)
            time.sleep(0.3)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            socketio.emit("log", {"texto": f"Erro ao processar: {e}", "tipo": "erro"})
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    canal.basic_consume(
        queue=config.QUEUE_GERAL,
        on_message_callback=callback,
        auto_ack=False,
    )

    try:
        while estado["consumindo"]:
            conexao.process_data_events(time_limit=1)
    except Exception as e:
        socketio.emit("log", {"texto": f"Consumidor desconectado: {e}", "tipo": "erro"})
    finally:
        try:
            if conexao and not conexao.is_closed:
                conexao.close()
        except Exception:
            pass
        estado["consumindo"] = False
        socketio.emit("log", {"texto": "Consumidor desconectado.", "tipo": "aviso"})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Telemetria - Interface Web")
    parser.add_argument("--nome", default="Anônimo", help="Seu nome (exibido no dashboard)")
    parser.add_argument("--role", default="todos",
                        choices=["produtor", "consumidor", "monitor", "todos"],
                        help="Papel: produtor, consumidor, monitor ou todos")
    parser.add_argument("--host", default=None, help="IP do RabbitMQ local")
    parser.add_argument("--url", default=None, help="URL do CloudAMQP")
    parser.add_argument("--port", type=int, default=5000, help="Porta do servidor web")
    args = parser.parse_args()

    estado["nome"] = args.nome
    estado["role"] = args.role

    if args.url:
        config.CLOUDAMQP_URL = args.url
    if args.host:
        config.RABBITMQ_HOST = args.host

    print(f"\n  Sistema de Telemetria - {args.nome}")
    print(f"  Role: {args.role}")
    print(f"  RabbitMQ: {get_host_display()}")
    print(f"  Dashboard: http://localhost:{args.port}\n")

    socketio.run(app, host="0.0.0.0", port=args.port, debug=False)
