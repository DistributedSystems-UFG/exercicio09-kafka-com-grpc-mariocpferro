"""
Gera os ficheiros Python a partir do .proto.
Execute uma única vez antes de iniciar os componentes:
    python generate_proto.py
"""

import subprocess
import sys

subprocess.run([
    sys.executable, '-m', 'grpc_tools.protoc',
    '-I../protos',
    '--python_out=.',
    '--grpc_python_out=.',
    '../protos/TemperatureService.proto'
], check=True)

print('Ficheiros gerados: TemperatureService_pb2.py  TemperatureService_pb2_grpc.py')
