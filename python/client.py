"""
Componente (4): Cliente gRPC.

Demonstra as três consultas disponíveis no TemperatureService:
  - GetLatestReading : leitura mais recente
  - GetHistory       : histórico das últimas N horas
  - GetStats         : estatísticas (min/max/média) das últimas N horas
"""

from __future__ import print_function
import logging

import grpc
import TemperatureService_pb2
import TemperatureService_pb2_grpc

import const


def run():
    with grpc.insecure_channel(const.GRPC_IP + ':' + const.GRPC_PORT) as channel:
        stub = TemperatureService_pb2_grpc.TemperatureServiceStub(channel)

        # --- Leitura mais recente ---
        resp = stub.GetLatestReading(TemperatureService_pb2.EmptyMessage())
        print('=== Leitura mais recente ===')
        print(f'  Sensor    : {resp.sensor_id}')
        print(f'  Temperatura: {resp.temperature:.2f} °C')
        print(f'  Média 2h  : {resp.avg_2h:.2f} °C')
        print(f'  Timestamp : {resp.timestamp}')

        # --- Histórico das últimas 1 hora ---
        resp = stub.GetHistory(TemperatureService_pb2.HistoryRequest(hours=1))
        print(f'\n=== Histórico (última 1 hora) — {len(resp.readings)} leituras ===')
        for r in resp.readings[-5:]:   # exibe apenas as 5 mais recentes
            print(f'  {r.timestamp}  temp={r.temperature:.2f}°C  avg_2h={r.avg_2h:.2f}°C')

        # --- Estatísticas das últimas 2 horas ---
        resp = stub.GetStats(TemperatureService_pb2.StatsRequest(hours=2))
        print(f'\n=== Estatísticas ({resp.period}) ===')
        print(f'  Mínima : {resp.min_temp:.2f} °C')
        print(f'  Máxima : {resp.max_temp:.2f} °C')
        print(f'  Média  : {resp.avg_temp:.2f} °C')
        print(f'  Total  : {resp.count} leituras')


if __name__ == '__main__':
    logging.basicConfig()
    run()
