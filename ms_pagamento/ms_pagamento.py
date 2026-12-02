"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Pagamento: cria as cobranças no Mock de Pagamento e recebe o resultado pelo Webhook.
"""

import pika
import requests
from flask import Flask, jsonify, request
import hashlib
import hmac
import json
import sys
import os
import threading
import time

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from banco_utils import abrir_banco
from config import HOST_HTTP, PORTA_PAGAMENTO, URL_MOCK, URL_WEBHOOK, WEBHOOK_SEGREDO
from crypto_utils import (carregar_chave_privada, carregar_chave_publica,
                          criar_evento, validar_evento, agora_iso)
from rabbit_utils import enviar_evento, consumir

# --- Configurações ---
FILA = 'Fila_Pagamento'
BANCO = 'ms_pagamento/dados/pagamento.db'
TENTATIVAS_MOCK = 3

chave_privada_pagamento = carregar_chave_privada('keys/pagamento/private.pem')
chave_publica_estoque = carregar_chave_publica('keys/pagamento/public_estoque.pem')
chave_publica_gateway = carregar_chave_publica('keys/pagamento/public_gateway.pem')

app = Flask(__name__)
lock = threading.Lock()

# --- Banco de dados ---

def criar_tabelas():
    with abrir_banco(BANCO) as banco:
        banco.execute('''CREATE TABLE IF NOT EXISTS cobrancas (
                             pedido_id TEXT PRIMARY KEY, cobranca_id TEXT UNIQUE NOT NULL,
                             cliente_id TEXT, valor REAL NOT NULL, checkout_url TEXT NOT NULL,
                             status TEXT NOT NULL, criado_em TEXT NOT NULL, atualizado_em TEXT NOT NULL)''')
        # Evita criar cobrança se o pedido.estoque_ok chegar depois da exclusão
        banco.execute('''CREATE TABLE IF NOT EXISTS pedidos_excluidos (
                             pedido_id TEXT PRIMARY KEY, motivo TEXT, excluido_em TEXT NOT NULL)''')

# --- Publicação ---

def publicar(routing_key, payload, ch=None):
    """Assina e publica um evento."""
    evento = criar_evento(routing_key, 'pagamento', payload, chave_privada_pagamento)
    enviar_evento(routing_key, evento, ch)
    print(f'[Pagamento] Publicado "{routing_key}" para o pedido {payload["pedido_id"][:8]}')

def publicar_link(ch, cobranca):
    payload = {
        'pedido_id':    cobranca['pedido_id'],
        'cobranca_id':  cobranca['cobranca_id'],
        'checkout_url': cobranca['checkout_url'],
        'valor':        cobranca['valor'],
    }
    publicar('pagamento.link_gerado', payload, ch)

# --- Integração com o Mock de Pagamento ---

def solicitar_cobranca(pedido_id, cliente_id, valor):
    """Pede uma cobrança ao Mock. Retorna {cobranca_id, checkout_url} ou None."""
    dados = {
        'pedido_id':   pedido_id,
        'cliente_id':  cliente_id,
        'valor':       valor,
        'descricao':   f'Pedido {pedido_id[:8]} - Loja SD',
        'webhook_url': URL_WEBHOOK,
    }
    for tentativa in range(1, TENTATIVAS_MOCK + 1):
        try:
            resposta = requests.post(f'{URL_MOCK}/api/cobrancas', json=dados, timeout=5)
            if resposta.status_code == 201:
                return resposta.json()
            print(f'[Pagamento] Mock respondeu HTTP {resposta.status_code}: {resposta.text[:200]}')
        except requests.RequestException as e:
            print(f'[Pagamento] Mock indisponível ({tentativa}/{TENTATIVAS_MOCK}): {type(e).__name__}')
        time.sleep(2)
    return None

# --- Processamento dos eventos ---

def criar_cobranca(ch, payload):
    pedido_id = payload.get('pedido_id')
    cliente_id = payload.get('cliente_id')
    valor = payload.get('valor_total')
    if not pedido_id or not isinstance(valor, (int, float)) or valor <= 0:
        print('[Pagamento] Evento descartado: pedido_id ou valor inválido.')
        return

    with abrir_banco(BANCO) as banco:
        if banco.execute('SELECT 1 FROM pedidos_excluidos WHERE pedido_id = ?', (pedido_id,)).fetchone():
            print(f'[Pagamento] Pedido {pedido_id[:8]} já excluído: cobrança não criada.')
            return
        existente = banco.execute('SELECT * FROM cobrancas WHERE pedido_id = ?', (pedido_id,)).fetchone()

    # Mensagem reentregue: repete o link sem criar outra cobrança
    if existente is not None:
        print(f'[Pagamento] Pedido {pedido_id[:8]} já tem cobrança ({existente["status"]}).')
        if existente['status'] == 'PENDENTE':
            publicar_link(ch, dict(existente))
        return

    resposta = solicitar_cobranca(pedido_id, cliente_id, valor)
    if resposta is None:
        # Sem provedor não há como pagar: o pedido é excluído e o estoque devolvido
        payload_recusa = {
            'pedido_id': pedido_id,
            'status':    'RECUSADO',
            'motivo':    'Provedor de pagamento indisponível',
        }
        publicar('pagamento.recusado', payload_recusa, ch)
        return

    agora = agora_iso()
    cobranca = {
        'pedido_id':     pedido_id,
        'cobranca_id':   resposta['cobranca_id'],
        'cliente_id':    cliente_id,
        'valor':         valor,
        'checkout_url':  resposta['checkout_url'],
        'status':        'PENDENTE',
        'criado_em':     agora,
        'atualizado_em': agora,
    }
    with abrir_banco(BANCO) as banco:
        banco.execute('INSERT INTO cobrancas VALUES (:pedido_id, :cobranca_id, :cliente_id, :valor, '
                      ':checkout_url, :status, :criado_em, :atualizado_em)', cobranca)

    print(f'[Pagamento] Cobrança {cobranca["cobranca_id"][:8]} criada para o pedido {pedido_id[:8]}')
    publicar_link(ch, cobranca)

def cancelar_cobranca(payload):
    pedido_id = payload.get('pedido_id')
    if not pedido_id:
        return

    with lock, abrir_banco(BANCO) as banco:
        banco.execute('INSERT OR IGNORE INTO pedidos_excluidos VALUES (?, ?, ?)',
                      (pedido_id, payload.get('motivo'), agora_iso()))
        canceladas = banco.execute("UPDATE cobrancas SET status = 'CANCELADA', atualizado_em = ? "
                                   "WHERE pedido_id = ? AND status = 'PENDENTE'",
                                   (agora_iso(), pedido_id)).rowcount

    if canceladas:
        print(f'[Pagamento] Cobrança do pedido {pedido_id[:8]} cancelada.')

def processar_evento(ch, method, properties, body):
    try:
        try:
            evento = json.loads(body)
        except Exception:
            print('[Pagamento] Mensagem com JSON inválido descartada.')
            return

        if method.routing_key == 'pedido.estoque_ok':
            payload, erro = validar_evento(evento, method.routing_key, 'estoque', chave_publica_estoque)
            if erro:
                print(f'[Pagamento] Evento descartado: {erro}.')
                return
            criar_cobranca(ch, payload)

        elif method.routing_key == 'pedido.excluido':
            payload, erro = validar_evento(evento, method.routing_key, 'gateway', chave_publica_gateway)
            if erro:
                print(f'[Pagamento] Evento descartado: {erro}.')
                return
            cancelar_cobranca(payload)

    except Exception as e:
        print(f'[Pagamento] Erro ao processar evento: {e}')
    finally:
        # Confirma só depois de processar: se o serviço cair antes, o evento é reentregue
        ch.basic_ack(delivery_tag=method.delivery_tag)

# --- Webhook do Mock de Pagamento ---

@app.post('/webhook/pagamento')
def receber_webhook():
    corpo = request.get_data()

    # 1. Valida a assinatura HMAC do Mock
    esperado = hmac.new(WEBHOOK_SEGREDO.encode(), corpo, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(esperado, request.headers.get('X-Webhook-Assinatura', '')):
        print('[Pagamento] Webhook rejeitado: assinatura inválida.')
        return jsonify({'erro': 'Assinatura do webhook inválida'}), 401

    try:
        dados = json.loads(corpo)
        cobranca_id = dados['cobranca_id']
        status = dados['status']
    except (ValueError, KeyError, TypeError):
        return jsonify({'erro': 'Corpo inválido: esperado {cobranca_id, status}'}), 400

    if status not in ('APROVADO', 'RECUSADO'):
        return jsonify({'erro': 'status deve ser APROVADO ou RECUSADO'}), 400

    with lock:
        # 2. Aceita apenas cobranças pendentes
        with abrir_banco(BANCO) as banco:
            cobranca = banco.execute('SELECT * FROM cobrancas WHERE cobranca_id = ?', (cobranca_id,)).fetchone()

        if cobranca is None:
            return jsonify({'erro': 'Cobrança desconhecida'}), 404

        if cobranca['status'] != 'PENDENTE':
            motivo = 'o pedido foi cancelado' if cobranca['status'] == 'CANCELADA' else 'ela já foi processada'
            print(f'[Pagamento] Webhook ignorado: cobrança {cobranca_id[:8]} está {cobranca["status"]}.')
            return jsonify({'erro': f'Cobrança {cobranca["status"]}: {motivo}.'}), 409

        # 3. Publica o resultado
        routing_key = 'pagamento.aprovado' if status == 'APROVADO' else 'pagamento.recusado'
        payload = {
            'pedido_id':     cobranca['pedido_id'],
            'cobranca_id':   cobranca_id,
            'valor':         cobranca['valor'],
            'status':        status,
            'motivo':        None if status == 'APROVADO' else 'Pagamento recusado pelo provedor',
            'processado_em': agora_iso(),
        }
        try:
            publicar(routing_key, payload)
        except pika.exceptions.AMQPError:
            # Sem confirmar o webhook, o Mock mantém a cobrança pendente
            return jsonify({'erro': 'Loja temporariamente indisponível'}), 503

        with abrir_banco(BANCO) as banco:
            banco.execute('UPDATE cobrancas SET status = ?, atualizado_em = ? WHERE cobranca_id = ?',
                          ('APROVADA' if status == 'APROVADO' else 'RECUSADA', agora_iso(), cobranca_id))

    return jsonify({'recebido': True, 'pedido_id': cobranca['pedido_id'], 'evento': routing_key})

# --- Função principal ---

def main():
    criar_tabelas()

    thread_consumo = threading.Thread(target=consumir, args=(FILA, processar_evento), daemon=True)
    thread_consumo.start()

    print(f'[Pagamento] Webhook em {URL_WEBHOOK}')
    app.run(host=HOST_HTTP, port=PORTA_PAGAMENTO, threaded=True)

if __name__ == '__main__':
    main()
