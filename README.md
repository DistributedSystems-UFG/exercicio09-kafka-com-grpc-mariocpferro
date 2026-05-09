# Exercício 9 — Kafka + gRPC

Implementação de um sistema mínimo que combina **pub-sub** (Kafka) e **cliente-servidor** (gRPC).

## Arquitetura

```
(1) sensor.py ──Kafka──► (2) processor.py ──Kafka──► (3) service.py ◄──gRPC──► (4) client.py
   [Produtor]   raw topic   [Consumidor/Produtor]  processed topic  [Consumidor/Serviço]  [Cliente]
```

| Componente | Papel | Descrição |
|---|---|---|
| `sensor.py` | Produtor | Simula sensor; publica em `temperature-raw` apenas quando variação ≥ 0,5 °C |
| `processor.py` | Consumidor/Produtor | Calcula média móvel das últimas 2h e publica em `temperature-processed` |
| `service.py` | Consumidor/Serviço | Persiste dados no SQLite e expõe serviço gRPC para consultas |
| `client.py` | Cliente gRPC | Consulta leitura mais recente, histórico e estatísticas |

## Dependências

```bash
pip install kafka-python grpcio grpcio-tools
```

## Configuração

Edite `python/const.py` com o endereço do broker Kafka e a porta gRPC:

```python
BROKER_ADDR = '172.31.91.151'   # broker Kafka (mesmo do exercício 7)
BROKER_PORT = '9092'
GRPC_IP     = 'localhost'        # serviço gRPC corre localmente
GRPC_PORT   = '50051'
```

## Geração do código gRPC

Execute **uma única vez** dentro da pasta `python/`:

```bash
cd python
python generate_proto.py
```

Isto cria `TemperatureService_pb2.py` e `TemperatureService_pb2_grpc.py`.

## Execução

Abra **quatro terminais** separados e execute na ordem indicada:

```bash
# Terminal 1 — serviço gRPC + consumidor Kafka
cd python && python service.py

# Terminal 2 — processador (consumidor/produtor Kafka)
cd python && python processor.py

# Terminal 3 — sensor simulado (produtor Kafka)
cd python && python sensor.py

# Terminal 4 — cliente gRPC (pode ser executado várias vezes)
cd python && python client.py
```

## Serviço gRPC — métodos disponíveis

| Método | Entrada | Saída | Descrição |
|---|---|---|---|
| `GetLatestReading` | `EmptyMessage` | `TemperatureReading` | Leitura mais recente armazenada |
| `GetHistory` | `HistoryRequest(hours)` | `TemperatureHistory` | Lista de leituras das últimas N horas |
| `GetStats` | `StatsRequest(hours)` | `TemperatureStats` | Min / max / média das últimas N horas |

## Fluxo de dados

```
sensor.py:
  leitura aleatória ──[variação ≥ 0,5°C]──► {sensor_id, temperature, timestamp}
                                                        │ Kafka: temperature-raw

processor.py:
  {sensor_id, temperature, timestamp} ──► janela deslizante 2h
                                      ──► {sensor_id, temperature, avg_2h, timestamp}
                                                        │ Kafka: temperature-processed

service.py (thread Kafka):
  {sensor_id, temperature, avg_2h, timestamp} ──► SQLite (temperatures.db)

service.py (thread gRPC) ◄──► client.py:
  GetLatestReading  → leitura mais recente
  GetHistory(hours) → lista de leituras do período
  GetStats(hours)   → min / max / média do período
```
