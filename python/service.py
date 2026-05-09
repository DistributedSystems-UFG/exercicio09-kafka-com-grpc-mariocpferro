"""
Componente (3): Consumidor/Web Service — servidor gRPC + consumidor Kafka.

Thread de background: consome PROCESSED_TOPIC e persiste no SQLite.
Thread principal:     serve requisições gRPC dos clientes.
"""

from concurrent import futures
from datetime import datetime, timezone, timedelta
import json
import logging
import sqlite3
import threading

import grpc
import TemperatureService_pb2
import TemperatureService_pb2_grpc

from kafka import KafkaConsumer
import const

DB_PATH  = 'temperatures.db'
db_lock  = threading.Lock()

# ---------------------------------------------------------------------------
# Banco de dados
# ---------------------------------------------------------------------------

def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute('''
        CREATE TABLE IF NOT EXISTS readings (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            sensor_id   TEXT,
            temperature REAL,
            avg_2h      REAL,
            timestamp   TEXT
        )
    ''')
    conn.commit()
    conn.close()

# ---------------------------------------------------------------------------
# Thread consumidora Kafka
# ---------------------------------------------------------------------------

def kafka_consumer_thread():
    consumer = KafkaConsumer(
        const.PROCESSED_TOPIC,
        bootstrap_servers=[const.BROKER_ADDR + ':' + const.BROKER_PORT],
        auto_offset_reset='latest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )
    print(f'[service/kafka] Consumindo "{const.PROCESSED_TOPIC}"')
    for msg in consumer:
        data = msg.value
        with db_lock:
            conn = sqlite3.connect(DB_PATH)
            conn.execute(
                'INSERT INTO readings (sensor_id, temperature, avg_2h, timestamp) '
                'VALUES (?, ?, ?, ?)',
                (data['sensor_id'], data['temperature'],
                 data['avg_2h'],    data['timestamp'])
            )
            conn.commit()
            conn.close()
        print(f'[service/kafka] Armazenado: {data}')

# ---------------------------------------------------------------------------
# Implementação gRPC
# ---------------------------------------------------------------------------

class TemperatureServer(TemperatureService_pb2_grpc.TemperatureServiceServicer):

    def GetLatestReading(self, request, context):
        with db_lock:
            conn = sqlite3.connect(DB_PATH)
            row = conn.execute(
                'SELECT sensor_id, temperature, avg_2h, timestamp '
                'FROM readings ORDER BY id DESC LIMIT 1'
            ).fetchone()
            conn.close()
        if row:
            return TemperatureService_pb2.TemperatureReading(
                sensor_id=row[0], temperature=row[1],
                avg_2h=row[2],    timestamp=row[3]
            )
        return TemperatureService_pb2.TemperatureReading(
            sensor_id='', temperature=0.0, avg_2h=0.0, timestamp=''
        )

    def GetHistory(self, request, context):
        hours = request.hours if request.hours > 0 else 1
        since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        with db_lock:
            conn = sqlite3.connect(DB_PATH)
            rows = conn.execute(
                'SELECT sensor_id, temperature, avg_2h, timestamp '
                'FROM readings WHERE timestamp >= ? ORDER BY timestamp',
                (since,)
            ).fetchall()
            conn.close()
        history = TemperatureService_pb2.TemperatureHistory()
        for row in rows:
            history.readings.append(TemperatureService_pb2.TemperatureReading(
                sensor_id=row[0], temperature=row[1],
                avg_2h=row[2],    timestamp=row[3]
            ))
        return history

    def GetStats(self, request, context):
        hours = request.hours if request.hours > 0 else 2
        since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        with db_lock:
            conn = sqlite3.connect(DB_PATH)
            row = conn.execute(
                'SELECT MIN(temperature), MAX(temperature), '
                '       AVG(temperature), COUNT(*) '
                'FROM readings WHERE timestamp >= ?',
                (since,)
            ).fetchone()
            conn.close()
        if row and row[3] > 0:
            return TemperatureService_pb2.TemperatureStats(
                min_temp=row[0], max_temp=row[1],
                avg_temp=row[2], count=row[3],
                period=f'Últimas {hours} hora(s)'
            )
        return TemperatureService_pb2.TemperatureStats(
            min_temp=0.0, max_temp=0.0, avg_temp=0.0, count=0,
            period=f'Últimas {hours} hora(s) — sem dados'
        )

# ---------------------------------------------------------------------------
# Inicialização
# ---------------------------------------------------------------------------

def serve():
    init_db()

    t = threading.Thread(target=kafka_consumer_thread, daemon=True)
    t.start()

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    TemperatureService_pb2_grpc.add_TemperatureServiceServicer_to_server(
        TemperatureServer(), server
    )
    server.add_insecure_port('[::]:' + const.GRPC_PORT)
    server.start()
    print(f'[service/grpc] Servidor gRPC escutando na porta {const.GRPC_PORT}')
    server.wait_for_termination()


if __name__ == '__main__':
    logging.basicConfig()
    serve()
