"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Entrega: simula a emissão da nota fiscal e o despacho dos pedidos pagos.
"""

import json
import sys
import os
import random
import time
from datetime import date, timedelta

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from banco_utils import abrir_banco
from config import ENTREGA_ATRASO
from crypto_utils import (carregar_chave_privada, carregar_chave_publica,
                          criar_evento, validar_evento, agora_iso)
from rabbit_utils import enviar_evento, consumir

# --- Configurações ---
FILA = 'Fila_Entrega'
BANCO = 'ms_entrega/dados/entrega.db'

chave_privada_entrega = carregar_chave_privada('keys/entrega/private.pem')
chave_publica_pagamento = carregar_chave_publica('keys/entrega/public_pagamento.pem')

# --- Banco de dados ---

def criar_tabelas():
    with abrir_banco(BANCO) as banco:
        banco.execute('''CREATE TABLE IF NOT EXISTS entregas (
                             numero_nf INTEGER PRIMARY KEY AUTOINCREMENT,
                             pedido_id TEXT UNIQUE NOT NULL, dados TEXT NOT NULL)''')

# --- Publicação ---

def publicar_enviado(ch, entrega):
    """Assina e publica o evento pedido.enviado."""
    evento = criar_evento('pedido.enviado', 'entrega', entrega, chave_privada_entrega)
    enviar_evento('pedido.enviado', evento, ch)
    print(f'[Entrega] Pedido {entrega["pedido_id"][:8]} enviado: NF {entrega["nota_fiscal"]["numero"]}, '
          f'rastreio {entrega["codigo_rastreio"]}')

# --- Processamento dos eventos ---

def despachar_pedido(ch, payload):
    pedido_id = payload.get('pedido_id')
    if not pedido_id:
        print('[Entrega] Evento descartado: pedido_id ausente.')
        return

    # Mensagem reentregue: repete o evento sem emitir outra nota
    with abrir_banco(BANCO) as banco:
        existente = banco.execute('SELECT dados FROM entregas WHERE pedido_id = ?', (pedido_id,)).fetchone()
    if existente is not None:
        publicar_enviado(ch, json.loads(existente['dados']))
        return

    print(f'[Entrega] Emitindo a nota fiscal do pedido {pedido_id[:8]}...')
    time.sleep(ENTREGA_ATRASO)

    with abrir_banco(BANCO) as banco:
        numero_nf = banco.execute('INSERT INTO entregas (pedido_id, dados) VALUES (?, ?)',
                                  (pedido_id, '{}')).lastrowid
        entrega = {
            'pedido_id': pedido_id,
            'nota_fiscal': {
                'numero':       numero_nf,
                'serie':        1,
                'chave_acesso': ''.join(random.choices('0123456789', k=44)),
                'valor':        payload.get('valor'),
                'emitida_em':   agora_iso(),
            },
            'transportadora':   'Correios (simulado)',
            'codigo_rastreio':  f'SD{random.randint(0, 999999999):09d}BR',
            'previsao_entrega': (date.today() + timedelta(days=random.randint(3, 8))).isoformat(),
            'enviado_em':       agora_iso(),
        }
        banco.execute('UPDATE entregas SET dados = ? WHERE pedido_id = ?', (json.dumps(entrega), pedido_id))

    publicar_enviado(ch, entrega)

def processar_evento(ch, method, properties, body):
    try:
        try:
            evento = json.loads(body)
        except Exception:
            print('[Entrega] Mensagem com JSON inválido descartada.')
            return

        # 1. Valida a assinatura do MS Pagamento
        payload, erro = validar_evento(evento, method.routing_key, 'pagamento', chave_publica_pagamento)
        if erro:
            print(f'[Entrega] Evento descartado: {erro}.')
            return

        # 2. Emite a nota fiscal e despacha
        despachar_pedido(ch, payload)

    except Exception as e:
        print(f'[Entrega] Erro ao processar evento: {e}')
    finally:
        # Confirma só depois de processar: se o serviço cair antes, o evento é reentregue
        ch.basic_ack(delivery_tag=method.delivery_tag)

# --- Função principal ---

def main():
    criar_tabelas()

    try:
        consumir(FILA, processar_evento)
    except KeyboardInterrupt:
        print('\n[Entrega] Encerrando...')

if __name__ == '__main__':
    main()
