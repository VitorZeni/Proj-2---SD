"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Acesso ao SQLite. Cada microsserviço tem o SEU banco (database per service),
em <pasta do serviço>/dados/<nome>.db. Nenhum serviço lê o banco de outro.
"""

import os
import sqlite3
from contextlib import contextmanager

def criar_acesso(caminho):
    """Devolve um gerenciador de contexto que abre, confirma e fecha uma conexão."""
    os.makedirs(os.path.dirname(caminho), exist_ok=True)

    @contextmanager
    def banco():
        # Uma conexão por operação: as threads HTTP e a de consumo não compartilham conexão
        conexao = sqlite3.connect(caminho, timeout=10)
        conexao.row_factory = sqlite3.Row
        try:
            yield conexao
            conexao.commit()
        except Exception:
            conexao.rollback()
            raise
        finally:
            conexao.close()

    with banco() as conexao:
        conexao.execute('PRAGMA journal_mode=WAL')
    return banco
