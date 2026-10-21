"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Entrega
  - Consome pagamento.aprovado, simula a emissão da Nota Fiscal e o despacho
    do produto e publica pedido.enviado.
"""

import json
import os
import random
import sys
import time
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from comum import config
from comum.banco import criar_acesso
from comum.log import criar_log
from comum.mensageria import FILA_ENTREGA, PAGAMENTO_APROVADO, PEDIDO_ENVIADO, Publicador, consumir
from comum.seguranca import agora_iso

log = criar_log('Entrega')
publicador = Publicador('entrega')
banco = criar_acesso(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dados', 'entrega.db'))

with banco() as con:
    con.execute('''CREATE TABLE IF NOT EXISTS entregas (
                       numero_nf INTEGER PRIMARY KEY AUTOINCREMENT,
                       pedido_id TEXT UNIQUE NOT NULL, dados TEXT NOT NULL)''')

def publicar_enviado(entrega, ctx):
    publicador.publicar(PEDIDO_ENVIADO, entrega, canal=ctx.canal)
    log(f'-> {PEDIDO_ENVIADO} (pedido {entrega["pedido_id"][:8]}, NF {entrega["nota_fiscal"]["numero"]}, '
        f'rastreio {entrega["codigo_rastreio"]})')

def tratar_pagamento_aprovado(payload, ctx):
    pedido_id = payload.get('pedido_id')
    if not pedido_id:
        log('pagamento.aprovado sem pedido_id, ignorado.')
        return

    with banco() as con:
        existente = con.execute('SELECT dados FROM entregas WHERE pedido_id = ?', (pedido_id,)).fetchone()
    if existente is not None:
        log(f'Pedido {pedido_id[:8]} já despachado: repetindo pedido.enviado.')
        publicar_enviado(json.loads(existente['dados']), ctx)
        return

    log(f'Emitindo nota fiscal e preparando o despacho do pedido {pedido_id[:8]}...')
    time.sleep(config.ENTREGA_ATRASO)

    with banco() as con:
        numero = con.execute('INSERT INTO entregas (pedido_id, dados) VALUES (?, ?)', (pedido_id, '{}')).lastrowid
        entrega = {
            'pedido_id': pedido_id,
            'nota_fiscal': {
                'numero':       numero,
                'serie':        1,
                'chave_acesso': ''.join(random.choices('0123456789', k=44)),
                'valor':        payload.get('valor'),
                'emitida_em':   agora_iso(),
            },
            'transportadora':   'Correios (simulado)',
            'codigo_rastreio':  f'SD{random.randint(0, 999_999_999):09d}BR',
            'previsao_entrega': (date.today() + timedelta(days=random.randint(3, 8))).isoformat(),
            'enviado_em':       agora_iso(),
        }
        con.execute('UPDATE entregas SET dados = ? WHERE pedido_id = ?', (json.dumps(entrega), pedido_id))

    publicar_enviado(entrega, ctx)

if __name__ == '__main__':
    try:
        consumir(fila=FILA_ENTREGA, tratadores={PAGAMENTO_APROVADO: tratar_pagamento_aprovado},
                 log=log, pasta_chaves='entrega')
    except KeyboardInterrupt:
        log('Encerrando...')
