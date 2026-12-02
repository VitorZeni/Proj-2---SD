"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Mock de Pagamento: sistema externo que cria cobranças, exibe o checkout e avisa a loja por Webhook.
"""

import requests
from flask import Flask, jsonify, render_template_string, request
import hashlib
import hmac
import json
import sys
import os
import threading
import uuid

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from config import HOST_HTTP, PORTA_MOCK, URL_MOCK, WEBHOOK_SEGREDO
from crypto_utils import agora_iso

app = Flask(__name__)

# --- Recursos compartilhados entre as threads ---
cobrancas = {}      # cobranca_id -> cobrança
lock = threading.Lock()

# --- Página de checkout ---

PAGINA_CHECKOUT = '''<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MockPay · Checkout</title>
<style>
  :root { --fundo:#eef2f7; --cartao:#fff; --texto:#1c2430; --suave:#5b6675; --borda:#dde3ea;
          --verde:#1f9d55; --vermelho:#d64545; --azul:#3557d6; }
  * { box-sizing: border-box; }
  body { margin:0; min-height:100vh; display:grid; place-items:center; padding:16px;
         font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
         background: var(--fundo); color: var(--texto); }
  .cartao { width:100%; max-width:420px; background:var(--cartao); border-radius:16px;
            box-shadow:0 10px 30px rgba(20,30,50,.12); overflow:hidden; }
  header { background:linear-gradient(135deg,#3557d6,#6a3fd1); color:#fff; padding:20px 24px; }
  header .marca { font-weight:700; font-size:20px; letter-spacing:.3px; }
  header .sub { opacity:.85; font-size:13px; margin-top:2px; }
  main { padding:24px; }
  .linha { display:flex; justify-content:space-between; gap:12px; padding:8px 0;
           border-bottom:1px dashed var(--borda); font-size:14px; }
  .linha span:first-child { color:var(--suave); }
  .valor { font-size:32px; font-weight:700; text-align:center; margin:18px 0 6px; }
  .aviso { font-size:12px; color:var(--suave); text-align:center; margin-bottom:18px; }
  .botoes { display:grid; gap:10px; }
  button { border:0; border-radius:10px; padding:14px; font-size:15px; font-weight:600;
           cursor:pointer; color:#fff; transition: filter .15s, transform .05s; }
  button:hover { filter:brightness(1.07); } button:active { transform:translateY(1px); }
  button:disabled { opacity:.5; cursor:not-allowed; }
  .aprovar { background:var(--verde); } .recusar { background:var(--vermelho); }
  .resultado { margin-top:18px; padding:14px; border-radius:10px; font-size:14px; display:none; }
  .resultado.ok { display:block; background:#e5f6ec; color:#14633a; }
  .resultado.erro { display:block; background:#fde8e8; color:#8a2323; }
  .resultado.info { display:block; background:#e8edfd; color:#273f9c; }
  footer { font-size:11px; color:var(--suave); text-align:center; padding:0 24px 18px; }
</style>
</head>
<body>
<div class="cartao">
  <header><div class="marca">MockPay</div><div class="sub">Provedor de pagamentos simulado</div></header>
  <main>
    {% if cobranca %}
      <div class="linha"><span>Descrição</span><span>{{ cobranca.descricao }}</span></div>
      <div class="linha"><span>Pedido</span><span>{{ cobranca.pedido_id[:8] }}</span></div>
      <div class="linha"><span>Cobrança</span><span>{{ cobranca.cobranca_id[:8] }}</span></div>
      <div class="valor">{{ valor_formatado }}</div>
      <div class="aviso">Escolha o resultado da simulação:</div>
      <div class="botoes">
        <button class="aprovar" data-status="APROVADO">✔ Pagamento Aprovado</button>
        <button class="recusar" data-status="RECUSADO">✖ Pagamento Recusado</button>
      </div>
      <div id="resultado" class="resultado"></div>
    {% else %}
      <div class="resultado erro" style="display:block">Cobrança não encontrada.</div>
    {% endif %}
  </main>
  <footer>Ambiente de testes — nenhum valor real é cobrado.</footer>
</div>
{% if cobranca %}
<script>
  const statusInicial = {{ cobranca.status | tojson }};
  const resultado = document.getElementById('resultado');
  const botoes = document.querySelectorAll('button[data-status]');

  function mostrar(tipo, texto) { resultado.className = 'resultado ' + tipo; resultado.textContent = texto; }
  function travar(sim) { botoes.forEach(b => b.disabled = sim); }

  if (statusInicial !== 'PENDENTE') {
    travar(true);
    mostrar('info', 'Esta cobrança já foi finalizada: ' + statusInicial + '.');
  }

  botoes.forEach(botao => botao.addEventListener('click', async () => {
    travar(true);
    mostrar('info', 'Processando e notificando a loja...');
    try {
      const resp = await fetch(location.pathname + '/decisao', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({status: botao.dataset.status})
      });
      const dados = await resp.json();
      if (resp.ok) {
        mostrar(dados.status === 'APROVADO' ? 'ok' : 'erro', dados.mensagem);
      } else {
        mostrar('erro', dados.mensagem || dados.erro || 'Falha ao processar.');
        if (resp.status === 502) travar(false);    // loja fora do ar: pode tentar de novo
      }
    } catch (e) {
      mostrar('erro', 'Sem conexão com o MockPay.');
      travar(false);
    }
  }));
</script>
{% endif %}
</body>
</html>'''

# --- Rotas REST (consumidas pelo MS Pagamento) ---

@app.post('/api/cobrancas')
def criar_cobranca():
    dados = request.get_json(silent=True) or {}
    pedido_id = dados.get('pedido_id')
    valor = dados.get('valor')
    webhook_url = dados.get('webhook_url')

    if not pedido_id or type(valor) not in (int, float) or valor <= 0:
        return jsonify({'erro': 'Informe pedido_id e valor > 0'}), 400
    if not isinstance(webhook_url, str) or not webhook_url.startswith(('http://', 'https://')):
        return jsonify({'erro': 'Informe uma webhook_url http(s)'}), 400

    cobranca_id = str(uuid.uuid4())
    cobranca = {
        'cobranca_id':  cobranca_id,
        'pedido_id':    str(pedido_id),
        'valor':        round(float(valor), 2),
        'descricao':    str(dados.get('descricao') or f'Pedido {pedido_id}'),
        'webhook_url':  webhook_url,
        'status':       'PENDENTE',
        'checkout_url': f'{URL_MOCK}/checkout/{cobranca_id}',
        'criada_em':    agora_iso(),
    }
    with lock:
        cobrancas[cobranca_id] = cobranca

    print(f'[Mock] Cobrança {cobranca_id[:8]} criada: R$ {cobranca["valor"]:.2f}')
    return jsonify({'cobranca_id': cobranca_id, 'checkout_url': cobranca['checkout_url'], 'status': 'PENDENTE'}), 201

@app.get('/api/cobrancas/<cobranca_id>')
def consultar_cobranca(cobranca_id):
    with lock:
        cobranca = cobrancas.get(cobranca_id)

    if cobranca is None:
        return jsonify({'erro': 'Cobrança não encontrada'}), 404
    return jsonify({chave: valor for chave, valor in cobranca.items() if chave != 'webhook_url'})

# --- Rotas do checkout ---

@app.get('/checkout/<cobranca_id>')
def abrir_checkout(cobranca_id):
    with lock:
        cobranca = dict(cobrancas[cobranca_id]) if cobranca_id in cobrancas else None

    valor = f'R$ {cobranca["valor"]:,.2f}'.translate(str.maketrans(',.', '.,')) if cobranca else ''
    pagina = render_template_string(PAGINA_CHECKOUT, cobranca=cobranca, valor_formatado=valor)
    return pagina, (200 if cobranca else 404)

def enviar_webhook(cobranca, status):
    """Faz o POST para a URL do MS Pagamento, assinado com HMAC-SHA256."""
    corpo = json.dumps({
        'cobranca_id': cobranca['cobranca_id'],
        'pedido_id':   cobranca['pedido_id'],
        'valor':       cobranca['valor'],
        'status':      status,
        'enviado_em':  agora_iso(),
    }).encode()
    assinatura = hmac.new(WEBHOOK_SEGREDO.encode(), corpo, hashlib.sha256).hexdigest()
    return requests.post(cobranca['webhook_url'], data=corpo, timeout=5,
                         headers={'Content-Type': 'application/json', 'X-Webhook-Assinatura': assinatura})

@app.post('/checkout/<cobranca_id>/decisao')
def decidir_pagamento(cobranca_id):
    status = (request.get_json(silent=True) or {}).get('status')
    if status not in ('APROVADO', 'RECUSADO'):
        return jsonify({'erro': 'status deve ser APROVADO ou RECUSADO'}), 400

    with lock:
        cobranca = cobrancas.get(cobranca_id)
        if cobranca is None:
            return jsonify({'erro': 'Cobrança não encontrada'}), 404
        if cobranca['status'] != 'PENDENTE':
            return jsonify({'erro': f'Esta cobrança já está {cobranca["status"]}.',
                            'status': cobranca['status']}), 409
        cobranca['status'] = 'PROCESSANDO'      # Impede dois cliques simultâneos

    print(f'[Mock] Usuário escolheu {status} na cobrança {cobranca_id[:8]}. Enviando webhook...')
    try:
        resposta = enviar_webhook(cobranca, status)
    except requests.RequestException as e:
        with lock:
            cobranca['status'] = 'PENDENTE'
        print(f'[Mock] Webhook falhou ({type(e).__name__}).')
        return jsonify({'erro': 'Não foi possível contatar a loja. Tente novamente.'}), 502

    if resposta.status_code == 200:
        novo_status = status
        codigo = 200
        mensagem = f'Pagamento {status.lower()}! Você já pode fechar esta aba.'
    elif resposta.status_code == 409:
        novo_status = 'REJEITADO_PELA_LOJA'
        codigo = 409
        mensagem = resposta.json().get('erro', 'A loja não aceitou este pagamento.')
    else:
        novo_status = 'PENDENTE'
        codigo = 502
        mensagem = f'A loja respondeu HTTP {resposta.status_code}. Tente novamente.'

    with lock:
        cobranca['status'] = novo_status

    print(f'[Mock] Webhook respondido com HTTP {resposta.status_code}: cobrança {cobranca_id[:8]} {novo_status}')
    return jsonify({'status': novo_status, 'mensagem': mensagem}), codigo

# --- Função principal ---

def main():
    print(f'[Mock] Mock de Pagamento em {URL_MOCK}')
    app.run(host=HOST_HTTP, port=PORTA_MOCK, threaded=True)

if __name__ == '__main__':
    main()
