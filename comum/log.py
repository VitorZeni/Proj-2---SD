"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Log simples no terminal, com horário e o nome do serviço.
"""

import sys
from datetime import datetime

# Evita UnicodeEncodeError ao imprimir acentos/símbolos em terminais cp1252
for fluxo in (sys.stdout, sys.stderr):
    try:
        fluxo.reconfigure(encoding='utf-8', errors='replace')
    except (AttributeError, ValueError):
        pass

def criar_log(servico):
    def log(mensagem):
        print(f'{datetime.now():%H:%M:%S} [{servico}] {mensagem}', flush=True)
    return log
