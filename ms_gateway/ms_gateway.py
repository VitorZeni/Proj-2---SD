"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Principal / API Gateway: API REST do frontend, tradução em eventos e notificações SSE dos pedidos.
"""

import pika
import requests
from flask import Flask, Response, jsonify, request
import json
import queue
import re
import sys
import os
import threading
import uuid

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from banco_utils import abrir_banco
from catalogo import CATEGORIAS
from config import HOST_HTTP, PORTA_GATEWAY, URL_ESTOQUE
from crypto_utils import (carregar_chave_privada, carregar_chave_publica,
                          criar_evento, validar_evento, agora_iso)
from rabbit_utils import enviar_evento, consumir

# --- Configurações ---
FILA = 'Fila_Gateway'
BANCO = 'ms_gateway/dados/gateway.db'
REGEX_EMAIL = re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
MAX_ITENS = 50
MAX_QUANTIDADE = 999

chave_privada_gateway = carregar_chave_privada('keys/gateway/private.pem')
chave_publica_estoque = carregar_chave_publica('keys/gateway/public_estoque.pem')
chave_publica_pagamento = carregar_chave_publica('keys/gateway/public_pagamento.pem')
chave_publica_entrega = carregar_chave_publica('keys/gateway/public_entrega.pem')

# Evento consumido -> (produtor, chave pública do produtor)
PRODUTORES = {
    'pedido.estoque_ok':     ('estoque', chave_publica_estoque),
    'estoque.indisponivel':  ('estoque', chave_publica_estoque),
    'pagamento.link_gerado': ('pagamento', chave_publica_pagamento),
    'pagamento.aprovado':    ('pagamento', chave_publica_pagamento),
    'pagamento.recusado':    ('pagamento', chave_publica_pagamento),
    'pedido.enviado':        ('entrega', chave_publica_entrega),
}

# --- Status dos pedidos ---
MENSAGENS_STATUS = {
    'AGUARDANDO_ESTOQUE':   'Pedido recebido. Aguardando confirmação do estoque.',
    'ESTOQUE_CONFIRMADO':   'Estoque confirmado. Gerando a cobrança...',
    'AGUARDANDO_PAGAMENTO': 'Link de pagamento disponível.',
    'PAGAMENTO_APROVADO':   'Pagamento aprovado! Preparando o envio.',
    'ENVIADO':              'Pedido enviado!',
    'ESTOQUE_INDISPONIVEL': 'Estoque indisponível. Pedido excluído.',
    'PAGAMENTO_RECUSADO':   'Pagamento recusado. Pedido excluído.',
    'CANCELADO':            'Pedido cancelado pelo cliente.',
}
CANCELAVEIS = {'AGUARDANDO_ESTOQUE', 'ESTOQUE_CONFIRMADO', 'AGUARDANDO_PAGAMENTO'}

# Evento -> (status de origem aceitos, novo status, campos copiados do payload, motivo da exclusão)
TRANSICOES = {
    'pedido.estoque_ok':     ({'AGUARDANDO_ESTOQUE'}, 'ESTOQUE_CONFIRMADO', ['valor_total'], None),
    'estoque.indisponivel':  ({'AGUARDANDO_ESTOQUE'}, 'ESTOQUE_INDISPONIVEL',
                              ['motivo', 'itens_indisponiveis'], 'estoque_indisponivel'),
    'pagamento.link_gerado': ({'ESTOQUE_CONFIRMADO'}, 'AGUARDANDO_PAGAMENTO', ['checkout_url', 'cobranca_id'], None),
    'pagamento.aprovado':    ({'ESTOQUE_CONFIRMADO', 'AGUARDANDO_PAGAMENTO'}, 'PAGAMENTO_APROVADO',
                              ['cobranca_id'], None),
    'pagamento.recusado':    ({'ESTOQUE_CONFIRMADO', 'AGUARDANDO_PAGAMENTO'}, 'PAGAMENTO_RECUSADO',
                              ['motivo'], 'pagamento_recusado'),
    'pedido.enviado':        ({'PAGAMENTO_APROVADO'}, 'ENVIADO',
                              ['nota_fiscal', 'transportadora', 'codigo_rastreio', 'previsao_entrega'], None),
}

app = Flask(__name__)

# --- Recursos compartilhados entre as threads ---
lock = threading.Lock()
conexoes_sse = {}           # cliente_id -> filas das abas conectadas
lock_sse = threading.Lock()

# --- Banco de dados ---

def criar_tabelas():
    with abrir_banco(BANCO) as banco:
        banco.execute('''CREATE TABLE IF NOT EXISTS pedidos (
                             id TEXT PRIMARY KEY, cliente_id TEXT NOT NULL,
                             criado_em TEXT NOT NULL, dados TEXT NOT NULL)''')
        banco.execute('CREATE INDEX IF NOT EXISTS idx_pedidos_cliente ON pedidos (cliente_id)')

def salvar_pedido(pedido):
    with abrir_banco(BANCO) as banco:
        banco.execute('INSERT OR REPLACE INTO pedidos VALUES (?, ?, ?, ?)',
                      (pedido['id'], pedido['cliente_id'], pedido['criado_em'], json.dumps(pedido)))

def buscar_pedido(pedido_id):
    with abrir_banco(BANCO) as banco:
        linha = banco.execute('SELECT dados FROM pedidos WHERE id = ?', (pedido_id,)).fetchone()
    return json.loads(linha['dados']) if linha else None

def buscar_pedidos_cliente(cliente_id):
    with abrir_banco(BANCO) as banco:
        linhas = banco.execute('SELECT dados FROM pedidos WHERE cliente_id = ? ORDER BY criado_em DESC',
                               (cliente_id,)).fetchall()
    return [json.loads(linha['dados']) for linha in linhas]

def remover_pedido(pedido_id):
    with abrir_banco(BANCO) as banco:
        banco.execute('DELETE FROM pedidos WHERE id = ?', (pedido_id,))

def mudar_status(pedido, status, campos=None):
    agora = agora_iso()
    pedido.update(campos or {})
    pedido['status'] = status
    pedido['atualizado_em'] = agora
    pedido['historico'].append({'status': status, 'mensagem': MENSAGENS_STATUS[status], 'em': agora})

# --- Notificações SSE ---

def enviar_sse(cliente_id, nome_evento, dados):
    """Coloca a mensagem na fila de cada aba do cliente. Retorna o número de abas."""
    mensagem = f'event: {nome_evento}\nid: {uuid.uuid4()}\ndata: {json.dumps(dados)}\n\n'
    with lock_sse:
        filas = list(conexoes_sse.get(cliente_id, ()))

    for fila in filas:
        try:
            fila.put_nowait(mensagem)
        except queue.Full:
            pass        # Aba travada: descarta para não bloquear o consumo
    return len(filas)

def notificar_pedido(pedido, origem):
    dados = {
        'origem':   origem,
        'mensagem': MENSAGENS_STATUS[pedido['status']],
        'pedido':   pedido,
    }
    abas = enviar_sse(pedido['cliente_id'], 'pedido', dados)
    print(f'[Gateway] SSE "{pedido["status"]}" do pedido {pedido["id"][:8]}: {abas} aba(s) do cliente')

# --- Publicação ---

def publicar(routing_key, payload):
    """Assina e publica um evento. Retorna True se foi enviado ao broker."""
    try:
        enviar_evento(routing_key, criar_evento(routing_key, 'gateway', payload, chave_privada_gateway))
        print(f'[Gateway] Publicado "{routing_key}"')
        return True
    except pika.exceptions.AMQPError as e:
        print(f'[Gateway] Falha ao publicar "{routing_key}" ({type(e).__name__}).')
        return False

# --- Processamento dos eventos ---

def atualizar_pedido(ch, routing_key, payload):
    origens, novo_status, campos, motivo_exclusao = TRANSICOES[routing_key]
    pedido_id = payload.get('pedido_id')

    # Eventos repetidos ou atrasados não alteram o pedido
    with lock:
        pedido = buscar_pedido(pedido_id) if pedido_id else None
        if pedido is None:
            print(f'[Gateway] Evento "{routing_key}" ignorado: pedido desconhecido.')
            return
        if pedido['status'] not in origens:
            print(f'[Gateway] Evento "{routing_key}" ignorado: pedido {pedido_id[:8]} está {pedido["status"]}.')
            return

        mudar_status(pedido, novo_status, {campo: payload[campo] for campo in campos if campo in payload})
        salvar_pedido(pedido)

    print(f'[Gateway] Pedido {pedido_id[:8]} agora está {novo_status}')

    # Estoque indisponível ou pagamento recusado: exclui o pedido
    if motivo_exclusao:
        payload_exclusao = {
            'pedido_id': pedido_id,
            'motivo':    motivo_exclusao,
            'itens':     pedido['itens'],
        }
        evento = criar_evento('pedido.excluido', 'gateway', payload_exclusao, chave_privada_gateway)
        enviar_evento('pedido.excluido', evento, ch)
        print(f'[Gateway] Publicado "pedido.excluido" para o pedido {pedido_id[:8]}')

    notificar_pedido(pedido, routing_key)

def processar_evento(ch, method, properties, body):
    try:
        try:
            evento = json.loads(body)
        except Exception:
            print('[Gateway] Mensagem com JSON inválido descartada.')
            return

        # 1. Valida a assinatura do produtor do evento
        produtor, chave_publica = PRODUTORES[method.routing_key]
        payload, erro = validar_evento(evento, method.routing_key, produtor, chave_publica)
        if erro:
            print(f'[Gateway] Evento descartado: {erro}.')
            return

        # 2. Atualiza o status e notifica o cliente
        atualizar_pedido(ch, method.routing_key, payload)

    except Exception as e:
        print(f'[Gateway] Erro ao processar evento: {e}')
    finally:
        # Confirma só depois de processar: se o serviço cair antes, o evento é reentregue
        ch.basic_ack(delivery_tag=method.delivery_tag)

# --- Funções das rotas ---

@app.after_request
def liberar_cors(resposta):
    resposta.headers['Access-Control-Allow-Origin'] = '*'
    resposta.headers['Access-Control-Allow-Headers'] = 'Content-Type'
    resposta.headers['Access-Control-Allow-Methods'] = 'GET, POST, DELETE, OPTIONS'
    return resposta

def erro_http(mensagem, status):
    return jsonify({'erro': mensagem}), status

def buscar_produtos(apenas_disponiveis):
    """Consulta o MS Estoque via REST. Retorna a lista ou None se ele estiver fora."""
    try:
        parametros = {'disponiveis': 'true'} if apenas_disponiveis else None
        resposta = requests.get(f'{URL_ESTOQUE}/produtos', params=parametros, timeout=3)
        resposta.raise_for_status()
        return resposta.json()
    except requests.RequestException as e:
        print(f'[Gateway] MS Estoque indisponível ({type(e).__name__}).')
        return None

def validar_interesse(email, categorias):
    """Retorna a mensagem de erro ou None se os dados forem válidos."""
    if not REGEX_EMAIL.match(email):
        return 'Informe um e-mail válido.'

    invalidas = [str(categoria) for categoria in categorias if categoria not in CATEGORIAS]
    if invalidas:
        return f'Categorias inválidas: {", ".join(invalidas)}.'
    return None

# --- Rotas de catálogo ---

@app.get('/api/produtos')
def listar_produtos():
    produtos = buscar_produtos(apenas_disponiveis=True)
    if produtos is None:
        return erro_http('MS Estoque indisponível no momento.', 503)
    return jsonify(produtos)

@app.get('/api/categorias')
def listar_categorias():
    return jsonify([{'id': categoria, **dados} for categoria, dados in CATEGORIAS.items()])

# --- Rotas de pedidos ---

@app.post('/api/pedidos')
def criar_pedido():
    dados = request.get_json(silent=True) or {}
    cliente_id = str(dados.get('cliente_id') or '').strip()
    cliente_nome = str(dados.get('cliente_nome') or '').strip()[:60]
    itens_pedidos = dados.get('itens')

    if not cliente_id or len(cliente_id) > 64:
        return erro_http('Informe o cliente_id.', 400)
    if not isinstance(itens_pedidos, list) or not itens_pedidos or len(itens_pedidos) > MAX_ITENS:
        return erro_http(f'Informe de 1 a {MAX_ITENS} itens.', 400)

    # 1. Valida os itens e soma as quantidades por produto
    quantidades = {}
    for item in itens_pedidos:
        produto_id = item.get('produto_id') if isinstance(item, dict) else None
        quantidade = item.get('quantidade') if isinstance(item, dict) else None
        if not isinstance(produto_id, str) or type(quantidade) is not int or not 1 <= quantidade <= MAX_QUANTIDADE:
            return erro_http(f'Cada item precisa de produto_id e quantidade entre 1 e {MAX_QUANTIDADE}.', 400)
        quantidades[produto_id] = quantidades.get(produto_id, 0) + quantidade

    # 2. Busca nome e preço no MS Estoque
    produtos = buscar_produtos(apenas_disponiveis=False)
    if produtos is None:
        return erro_http('MS Estoque indisponível no momento.', 503)
    catalogo = {produto['id']: produto for produto in produtos}

    itens = []
    for produto_id, quantidade in quantidades.items():
        produto = catalogo.get(produto_id)
        if produto is None:
            return erro_http(f'Produto {produto_id} não existe.', 400)
        itens.append({
            'produto_id':     produto_id,
            'nome':           produto['nome'],
            'icone':          produto.get('icone'),
            'quantidade':     quantidade,
            'preco_unitario': produto['preco'],
        })

    agora = agora_iso()
    pedido = {
        'id':            str(uuid.uuid4()),
        'cliente_id':    cliente_id,
        'cliente_nome':  cliente_nome,
        'itens':         itens,
        'valor_total':   round(sum(i['quantidade'] * i['preco_unitario'] for i in itens), 2),
        'status':        'AGUARDANDO_ESTOQUE',
        'criado_em':     agora,
        'atualizado_em': agora,
        'historico':     [{'status': 'AGUARDANDO_ESTOQUE',
                           'mensagem': MENSAGENS_STATUS['AGUARDANDO_ESTOQUE'], 'em': agora}],
    }

    # 3. Salva antes de publicar: a resposta do Estoque pode chegar antes desta rota terminar
    with lock:
        salvar_pedido(pedido)

    payload = {
        'pedido_id':   pedido['id'],
        'cliente_id':  cliente_id,
        'itens':       itens,
        'valor_total': pedido['valor_total'],
        'criado_em':   agora,
    }
    if not publicar('pedido.criado', payload):
        remover_pedido(pedido['id'])
        return erro_http('Serviço de mensageria indisponível. Tente novamente.', 503)

    print(f'[Gateway] Pedido {pedido["id"][:8]} criado por {cliente_nome or cliente_id[:8]}')
    notificar_pedido(pedido, 'pedido.criado')
    return jsonify(pedido), 201

@app.get('/api/pedidos')
def listar_pedidos():
    cliente_id = request.args.get('cliente_id', '').strip()
    if not cliente_id:
        return erro_http('Informe o parâmetro cliente_id.', 400)
    return jsonify(buscar_pedidos_cliente(cliente_id))

@app.get('/api/pedidos/<pedido_id>')
def obter_pedido(pedido_id):
    pedido = buscar_pedido(pedido_id)
    if pedido is None:
        return erro_http('Pedido não encontrado.', 404)
    return jsonify(pedido)

@app.delete('/api/pedidos/<pedido_id>')
def cancelar_pedido(pedido_id):
    cliente_id = request.args.get('cliente_id', '').strip()
    if not cliente_id:
        return erro_http('Informe o parâmetro cliente_id.', 400)

    with lock:
        pedido = buscar_pedido(pedido_id)
        if pedido is None:
            return erro_http('Pedido não encontrado.', 404)
        if cliente_id != pedido['cliente_id']:
            return erro_http('Este pedido pertence a outro cliente.', 403)
        if pedido['status'] not in CANCELAVEIS:
            return erro_http(f'Pedido {pedido["status"]} não pode mais ser cancelado.', 409)

        payload = {
            'pedido_id': pedido_id,
            'motivo':    'cancelado_pelo_cliente',
            'itens':     pedido['itens'],
        }
        if not publicar('pedido.excluido', payload):
            return erro_http('Serviço de mensageria indisponível. Tente novamente.', 503)

        mudar_status(pedido, 'CANCELADO')
        salvar_pedido(pedido)

    notificar_pedido(pedido, 'pedido.excluido')
    return jsonify(pedido)

# --- Rotas de interesse em promoções ---

@app.post('/api/interesses')
def registrar_interesse():
    dados = request.get_json(silent=True) or {}
    email = str(dados.get('email') or '').strip().lower()
    categorias = dados.get('categorias')
    if not isinstance(categorias, list) or not categorias:
        return erro_http('Selecione ao menos uma categoria.', 400)

    categorias = list(dict.fromkeys(categorias))
    problema = validar_interesse(email, categorias)
    if problema:
        return erro_http(problema, 400)

    payload = {
        'acao':       'registrar',
        'email':      email,
        'categorias': categorias,
        'em':         agora_iso(),
    }
    if not publicar('interesse.promocao', payload):
        return erro_http('Serviço de mensageria indisponível. Tente novamente.', 503)

    return jsonify({'mensagem': f'Interesse registrado para {email}.', 'email': email, 'categorias': categorias}), 202

@app.delete('/api/interesses/<path:email>')
def cancelar_interesse(email):
    email = email.strip().lower()
    categorias = [categoria for categoria in request.args.get('categorias', '').split(',') if categoria]
    problema = validar_interesse(email, categorias)
    if problema:
        return erro_http(problema, 400)

    # Sem categorias, cancela todas
    payload = {
        'acao':       'cancelar',
        'email':      email,
        'categorias': categorias,
        'em':         agora_iso(),
    }
    if not publicar('interesse.promocao', payload):
        return erro_http('Serviço de mensageria indisponível. Tente novamente.', 503)

    alvo = ', '.join(categorias) if categorias else 'todas as categorias'
    return jsonify({'mensagem': f'Interesse de {email} cancelado ({alvo}).', 'email': email,
                    'categorias': categorias}), 202

# --- Rota SSE ---

@app.get('/api/eventos/<cliente_id>')
def conectar_sse(cliente_id):
    fila = queue.Queue(maxsize=200)
    with lock_sse:
        conexoes_sse.setdefault(cliente_id, set()).add(fila)
    print(f'[Gateway] SSE conectado: cliente {cliente_id[:8]}')

    def gerar_mensagens():
        try:
            yield 'retry: 3000\n\n'
            yield f'event: conectado\ndata: {json.dumps({"cliente_id": cliente_id, "em": agora_iso()})}\n\n'
            while True:
                try:
                    yield fila.get(timeout=15)
                except queue.Empty:
                    yield ': keep-alive\n\n'    # Detecta abas fechadas
        finally:
            with lock_sse:
                filas = conexoes_sse.get(cliente_id)
                if filas is not None:
                    filas.discard(fila)
                    if not filas:
                        del conexoes_sse[cliente_id]
            print(f'[Gateway] SSE desconectado: cliente {cliente_id[:8]}')

    return Response(gerar_mensagens(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})

@app.get('/api/saude')
def verificar_saude():
    with lock_sse:
        total = sum(len(filas) for filas in conexoes_sse.values())
    return jsonify({'status': 'ok', 'conexoes_sse': total})

# --- Função principal ---

def main():
    criar_tabelas()

    thread_consumo = threading.Thread(target=consumir, args=(FILA, processar_evento), daemon=True)
    thread_consumo.start()

    print(f'[Gateway] API REST em http://{HOST_HTTP}:{PORTA_GATEWAY}/api')
    app.run(host=HOST_HTTP, port=PORTA_GATEWAY, threaded=True)

if __name__ == '__main__':
    main()
