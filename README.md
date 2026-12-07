# Sistema de Telemetria de Sensores com RabbitMQ

**Disciplina:** Sistemas Distribuídos  
**Professor:** Dr. José Torres Neto  
**Instituição:** Universidade Federal do Piauí — Departamento de Computação

## Integrantes

| Nome |
|------|
| Ana Beatriz dos Santos Sousa Costa |
| Diego Bruno Sousa Silva |
| José Nelson Fernandes da Silva |

## Descrição

Sistema distribuído de telemetria que simula sensores enviando leituras
de temperatura e alertas para um broker de mensagens (RabbitMQ).

A aplicação implementa o paradigma **Publish-Subscribe** com roteamento
por tópico, onde um **produtor** publica mensagens no broker e múltiplos
**consumidores** as recebem e processam de forma assíncrona e independente.

O projeto possui duas formas de uso:

- **Interface Web** (Flask + WebSocket) — dashboard em tempo real com controle visual do produtor e consumidores.
- **Terminal** (scripts Python) — execução clássica por linha de comando.

## Tecnologia Utilizada

- **RabbitMQ** — broker de mensagens open-source que implementa o protocolo AMQP.
- **Python 3** com a biblioteca **pika** para comunicação com o RabbitMQ.
- **Flask + Flask-SocketIO** para a interface web em tempo real.
- **Docker** para execução local do RabbitMQ (opcional).
- **CloudAMQP** como alternativa para execução com o broker na nuvem (cada integrante em seu computador).

## Arquitetura

```
┌──────────────┐                                  ┌──────────────────┐
│   Produtor   │                                  │  Consumidor 1    │
│  (Cliente)   │──────►  ┌──────────────────┐ ──► │  (Worker)        │
└──────────────┘         │    RabbitMQ       │     └──────────────────┘
                         │  Exchange Topic   │
                         │  Filas Duráveis   │     ┌──────────────────┐
                         └──────────────────┘ ──► │  Consumidor 2    │
                                                   │  (Worker)        │
                                                   └──────────────────┘
```

O produtor publica mensagens no exchange do tipo `topic`. O RabbitMQ
roteia as mensagens para as filas de acordo com a routing key. Os
consumidores recebem as mensagens de suas respectivas filas e as
processam de forma independente.

## Mecanismos de Sistemas Distribuídos Demonstrados

### 1. Comunicação Assíncrona (Publish-Subscribe)

O produtor envia mensagens ao broker sem esperar resposta dos consumidores
(fire-and-forget). O desacoplamento entre produtor e consumidor é garantido
pelo RabbitMQ, que atua como intermediário. Utiliza-se um exchange do tipo
`topic`, permitindo roteamento por padrões de routing key
(`sensor.temperatura`, `sensor.alerta`).

### 2. Tolerância a Falhas com ACK Manual

As mensagens só são removidas da fila após confirmação explícita do
consumidor (`basic_ack`). Caso um consumidor falhe antes de confirmar, o
RabbitMQ reenvia a mensagem para outro consumidor disponível. Isso garante
que nenhuma mensagem seja perdida, mesmo em caso de falhas.

### 3. Persistência de Mensagens

As filas são declaradas como duráveis (`durable=True`) e as mensagens são
publicadas com `delivery_mode=2` (persistente). Isso garante que tanto as
filas quanto as mensagens sobrevivem a reinícios do broker.

### 4. Distribuição Justa (QoS / Prefetch)

O parâmetro `prefetch_count=1` garante que cada worker recebe apenas uma
mensagem por vez. Assim, um worker mais lento não acumula mensagens
enquanto outro fica ocioso — a carga é distribuída de forma equilibrada.

## Pré-requisitos

- Python 3.8 ou superior
- Docker (para execução local do RabbitMQ) **ou** conta gratuita no [CloudAMQP](https://www.cloudamqp.com)

## Instalação

```bash
pip install -r requirements.txt
```

Dependências: `pika`, `flask`, `flask-socketio`, `eventlet`.

## Como Executar

### Opção A — RabbitMQ local com Docker

1. Suba o RabbitMQ:

```bash
docker-compose up -d
```

2. Execute a aplicação web:

```bash
cd src
python app.py --nome "Seu Nome" --role todos
```

3. Acesse o dashboard em http://localhost:5000

O painel administrativo do RabbitMQ fica disponível em http://localhost:15672 (usuário: `admin`, senha: `admin`).

### Opção B — RabbitMQ na nuvem (CloudAMQP)

Permite que cada integrante rode a aplicação em seu próprio computador,
conectando-se ao mesmo broker na nuvem.

1. Crie uma conta gratuita em https://www.cloudamqp.com (plano Little Lemur).
2. Copie a URL AMQP fornecida.
3. Cada integrante executa em seu computador:

```bash
cd src
python app.py --nome "Seu Nome" --role produtor --url "amqps://SUA_URL_AQUI"
python app.py --nome "Seu Nome" --role consumidor --url "amqps://SUA_URL_AQUI"
```

4. Acesse http://localhost:5000 no navegador.

Para rodar múltiplas instâncias no mesmo computador, use portas diferentes:

```bash
python app.py --nome "Produtor" --role produtor --port 5000 --url "URL"
python app.py --nome "Consumidor 1" --role consumidor --port 5001 --url "URL"
python app.py --nome "Consumidor 2" --role consumidor --port 5002 --url "URL"
```

### Uso pelo terminal (sem interface web)

```bash
cd src
python produtor.py                        # Inicia o produtor
python consumidor.py Worker-1 geral       # Consumidor na fila geral
python consumidor.py Worker-2 alertas     # Consumidor na fila de alertas
python verificar_filas.py                 # Exibe o estado das filas
```

## Estrutura do Projeto

```
trab-final-sd/
├── docker-compose.yml        # Configuração Docker para o RabbitMQ
├── requirements.txt          # Dependências Python
├── README.md                 # Este arquivo
└── src/
    ├── config.py             # Configurações (conexão local ou nuvem)
    ├── conexao.py            # Módulo de conexão com o RabbitMQ
    ├── app.py                # Interface web (Flask + WebSocket)
    ├── produtor.py           # Produtor via terminal
    ├── consumidor.py         # Consumidor via terminal
    ├── verificar_filas.py    # Utilitário para verificar estado das filas
    └── templates/
        └── index.html        # Página do dashboard web
```
