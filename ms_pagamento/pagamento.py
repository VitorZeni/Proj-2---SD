"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Pagamento
  - Consome pedido.estoque_ok e solicita ao Mock de Pagamento (REST) a criação
    de uma cobrança, informando a URL do seu Webhook. Publica
    pagamento.link_gerado com a URL de checkout devolvida pelo Mock.
  - POST /webhook/pagamento: recebe do Mock o status APROVADO ou RECUSADO
    (com assinatura HMAC) e publica pagamento.aprovado ou pagamento.recusado.
  - Consome pedido.excluido para cancelar cobranças de pedidos excluídos.
"""

import hashlib
import hmac
import json
import os
import sys
import threading
import time

import pika
import requests
from flask import Flask, jsonify, request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from comum import config
from comum.banco import criar_acesso
from comum.log import criar_log
from comum.mensageria import (FILA_PAGAMENTO, PAGAMENTO_APROVADO, PAGAMENTO_LINK_GERADO, PAGAMENTO_RECUSADO,
                              PEDIDO_ESTOQUE_OK, PEDIDO_EXCLUIDO, Publicador, consumir)
from comum.seguranca import agora_iso

log = criar_log('Pagamento')
app = Flask(__name__)
publicador = Publicador('pagamento')
banco = None
lock_cobrancas = threading.Lock()   # webhook (thread HTTP) x pedido.excluido (thread de consumo)

TENTATIVAS_MOCK = 3

# --- Persistência ---

def iniciar_banco():
    global banco
    banco = criar_acesso(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dados', 'pagamento.db'))
    with banco() as con:
        con.execute('''CREATE TABLE IF NOT EXISTS cobrancas (
                           pedido_id TEXT PRIMARY KEY, cobranca_id TEXT UNIQUE NOT NULL,
                           cliente_id TEXT, valor REAL NOT NULL, checkout_url TEXT NOT NULL,
                           status TEXT NOT NULL, criado_em TEXT NOT NULL, atualizado_em TEXT NOT NULL)''')
        # Pedidos excluídos: evita criar cobrança se o pedido.estoque_ok chegar depois da exclusão
        con.execute('''CREATE TABLE IF NOT EXISTS pedidos_excluidos (
                           pedido_id TEXT PRIMARY KEY, motivo TEXT, excluido_em TEXT NOT NULL)''')

# --- Integração com o Mock de Pagamento (REST) ---

def solicitar_cobranca(pedido_id, cliente_id, valor):
    """Pede ao Mock uma cobrança. Devolve {cobranca_id, checkout_url} ou None."""
    corpo = {
        'pedido_id':   pedido_id,
        'cliente_id':  cliente_id,
        'valor':       valor,
        'descricao':   f'Pedido {pedido_id[:8]} - Loja SD',
        'webhook_url': config.URL_WEBHOOK_PAGAMENTO,
    }
    for tentativa in range(1, TENTATIVAS_MOCK + 1):
        try:
            resposta = requests.post(f'{config.URL_MOCK_PAGAMENTO}/api/cobrancas', json=corpo, timeout=5)
            if resposta.status_code == 201:
                return resposta.json()
            log(f'Mock respondeu HTTP {resposta.status_code}: {resposta.text[:200]}')
        except requests.RequestException as e:
            log(f'Mock de Pagamento indisponível (tentativa {tentativa}/{TENTATIVAS_MOCK}): {type(e).__name__}')
        time.sleep(2)
    return None

# --- Eventos ---

def publicar_link(cobranca, ctx):
    publicador.publicar(PAGAMENTO_LINK_GERADO, {
        'pedido_id':    cobranca['pedido_id'],
        'cobranca_id':  cobranca['cobranca_id'],
        'checkout_url': cobranca['checkout_url'],
        'valor':        cobranca['valor'],
    }, canal=ctx.canal)
    log(f'-> {PAGAMENTO_LINK_GERADO} (pedido {cobranca["pedido_id"][:8]}): {cobranca["checkout_url"]}')

def tratar_estoque_ok(payload, ctx):
    pedido_id, cliente_id, valor = payload.get('pedido_id'), payload.get('cliente_id'), payload.get('valor_total')
    if not pedido_id or not isinstance(valor, (int, float)) or valor <= 0:
        log('Evento pedido.estoque_ok sem pedido_id/valor válidos, ignorado.')
        return

    with banco() as con:
        if con.execute('SELECT 1 FROM pedidos_excluidos WHERE pedido_id = ?', (pedido_id,)).fetchone():
            log(f'Pedido {pedido_id[:8]} já foi excluído: cobrança não criada.')
            return
        existente = con.execute('SELECT * FROM cobrancas WHERE pedido_id = ?', (pedido_id,)).fetchone()
    if existente is not None:
        log(f'Pedido {pedido_id[:8]} já possui cobrança ({existente["status"]}).')
        if existente['status'] == 'PENDENTE':
            publicar_link(dict(existente), ctx)
        return

    resposta = solicitar_cobranca(pedido_id, cliente_id, valor)
    if resposta is None:
        # Sem provedor não há como pagar: recusa, e o pedido é excluído e o estoque devolvido
        publicador.publicar(PAGAMENTO_RECUSADO, {
            'pedido_id': pedido_id, 'status': 'RECUSADO',
            'motivo': 'Provedor de pagamento indisponível',
        }, canal=ctx.canal)
        log(f'-> {PAGAMENTO_RECUSADO} (pedido {pedido_id[:8]}: provedor indisponível)')
        return

    agora = agora_iso()
    cobranca = {'pedido_id': pedido_id, 'cobranca_id': resposta['cobranca_id'], 'cliente_id': cliente_id,
                'valor': valor, 'checkout_url': resposta['checkout_url'], 'status': 'PENDENTE',
                'criado_em': agora, 'atualizado_em': agora}
    with banco() as con:
        con.execute('INSERT INTO cobrancas VALUES (:pedido_id, :cobranca_id, :cliente_id, :valor, '
                    ':checkout_url, :status, :criado_em, :atualizado_em)', cobranca)
    log(f'Cobrança {cobranca["cobranca_id"][:8]} criada no Mock (pedido {pedido_id[:8]}, R$ {valor:.2f})')
    publicar_link(cobranca, ctx)

def tratar_pedido_excluido(payload, ctx):
    pedido_id = payload.get('pedido_id')
    if not pedido_id:
        return
    with lock_cobrancas, banco() as con:
        con.execute('INSERT OR IGNORE INTO pedidos_excluidos VALUES (?, ?, ?)',
                    (pedido_id, payload.get('motivo'), agora_iso()))
        cancelada = con.execute("UPDATE cobrancas SET status = 'CANCELADA', atualizado_em = ? "
                                "WHERE pedido_id = ? AND status = 'PENDENTE'", (agora_iso(), pedido_id)).rowcount
    if cancelada:
        log(f'Cobrança do pedido {pedido_id[:8]} cancelada (pedido excluído).')

TRATADORES = {
    PEDIDO_ESTOQUE_OK: tratar_estoque_ok,
    PEDIDO_EXCLUIDO:   tratar_pedido_excluido,
}

# --- Webhook do Mock de Pagamento ---

@app.post('/webhook/pagamento')
def receber_webhook():
    corpo = request.get_data()
    esperado = hmac.new(config.WEBHOOK_SEGREDO.encode(), corpo, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(esperado, request.headers.get('X-Webhook-Assinatura', '')):
        log('[x] Webhook rejeitado: assinatura HMAC inválida.')
        return jsonify({'erro': 'Assinatura do webhook inválida'}), 401

    try:
        dados = json.loads(corpo)
        cobranca_id, status = dados['cobranca_id'], dados['status']
    except (ValueError, KeyError, TypeError):
        return jsonify({'erro': 'Corpo inválido: esperado {cobranca_id, status}'}), 400
    if status not in ('APROVADO', 'RECUSADO'):
        return jsonify({'erro': 'status deve ser APROVADO ou RECUSADO'}), 400

    with lock_cobrancas:
        with banco() as con:
            linha = con.execute('SELECT * FROM cobrancas WHERE cobranca_id = ?', (cobranca_id,)).fetchone()
        if linha is None:
            return jsonify({'erro': 'Cobrança desconhecida'}), 404
        cobranca = dict(linha)
        if cobranca['status'] != 'PENDENTE':
            motivo = 'o pedido foi cancelado' if cobranca['status'] == 'CANCELADA' else 'ela já foi processada'
            log(f'Webhook ignorado: cobrança {cobranca_id[:8]} está {cobranca["status"]}.')
            return jsonify({'erro': f'Cobrança {cobranca["status"]}: {motivo}.'}), 409

        evento = PAGAMENTO_APROVADO if status == 'APROVADO' else PAGAMENTO_RECUSADO
        try:
            publicador.publicar(evento, {
                'pedido_id':    cobranca['pedido_id'],
                'cobranca_id':  cobranca_id,
                'valor':        cobranca['valor'],
                'status':       status,
                'motivo':       None if status == 'APROVADO' else 'Pagamento recusado pelo provedor',
                'processado_em': agora_iso(),
            })
        except pika.exceptions.AMQPError:
            # Não confirma o webhook: o Mock mantém a cobrança pendente e o usuário pode tentar de novo
            return jsonify({'erro': 'Loja temporariamente indisponível'}), 503

        with banco() as con:
            con.execute('UPDATE cobrancas SET status = ?, atualizado_em = ? WHERE cobranca_id = ?',
                        ('APROVADA' if status == 'APROVADO' else 'RECUSADA', agora_iso(), cobranca_id))

    log(f'Webhook: pagamento {status} (pedido {cobranca["pedido_id"][:8]}) -> {evento}')
    return jsonify({'recebido': True, 'pedido_id': cobranca['pedido_id'], 'evento': evento})

# --- Função principal ---

def main():
    iniciar_banco()
    threading.Thread(target=consumir, daemon=True,
                     kwargs=dict(fila=FILA_PAGAMENTO, tratadores=TRATADORES, log=log,
                                 pasta_chaves='pagamento')).start()
    log(f'Webhook em {config.URL_WEBHOOK_PAGAMENTO}')
    app.run(host=config.HOST_HTTP, port=config.PORTA_PAGAMENTO, threaded=True)

if __name__ == '__main__':
    main()
