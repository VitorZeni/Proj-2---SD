"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Principal / API Gateway
  - Expõe a API REST consumida pelo frontend.
  - Consulta os produtos diretamente no MS Estoque (REST).
  - Traduz as ações do usuário em eventos assinados: pedido.criado,
    pedido.excluido e interesse.promocao.
  - Consome pedido.estoque_ok, estoque.indisponivel, pagamento.link_gerado,
    pagamento.aprovado, pagamento.recusado e pedido.enviado, atualiza o status
    dos pedidos (SQLite) e publica pedido.excluido quando o estoque está
    indisponível ou o pagamento é recusado.
  - Mantém as conexões SSE e envia ao cliente, em tempo real, cada mudança
    de estado dos SEUS pedidos.
"""

import json
import os
import queue
import re
import sys
import threading
import uuid

import pika
import requests
from flask import Flask, Response, jsonify, request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from comum import config
from comum.banco import criar_acesso
from comum.catalogo import CATEGORIAS
from comum.log import criar_log
from comum.mensageria import (ESTOQUE_INDISPONIVEL, FILA_GATEWAY, INTERESSE_PROMOCAO, PAGAMENTO_APROVADO,
                              PAGAMENTO_LINK_GERADO, PAGAMENTO_RECUSADO, PEDIDO_CRIADO, PEDIDO_ENVIADO,
                              PEDIDO_ESTOQUE_OK, PEDIDO_EXCLUIDO, Publicador, consumir)
from comum.seguranca import agora_iso

log = criar_log('Gateway')
app = Flask(__name__)
publicador = Publicador('gateway')
banco = None
lock_pedidos = threading.Lock()     # leitura-modificação-escrita dos pedidos entre threads

REGEX_EMAIL = re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
MAX_ITENS = 50
MAX_QUANTIDADE = 999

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

# evento consumido -> (status de origem aceitos, novo status, campos do payload copiados, motivo da exclusão)
TRANSICOES = {
    PEDIDO_ESTOQUE_OK:     ({'AGUARDANDO_ESTOQUE'}, 'ESTOQUE_CONFIRMADO', ['valor_total'], None),
    ESTOQUE_INDISPONIVEL:  ({'AGUARDANDO_ESTOQUE'}, 'ESTOQUE_INDISPONIVEL',
                            ['motivo', 'itens_indisponiveis'], 'estoque_indisponivel'),
    PAGAMENTO_LINK_GERADO: ({'ESTOQUE_CONFIRMADO'}, 'AGUARDANDO_PAGAMENTO', ['checkout_url', 'cobranca_id'], None),
    PAGAMENTO_APROVADO:    ({'ESTOQUE_CONFIRMADO', 'AGUARDANDO_PAGAMENTO'}, 'PAGAMENTO_APROVADO',
                            ['cobranca_id'], None),
    PAGAMENTO_RECUSADO:    ({'ESTOQUE_CONFIRMADO', 'AGUARDANDO_PAGAMENTO'}, 'PAGAMENTO_RECUSADO',
                            ['motivo'], 'pagamento_recusado'),
    PEDIDO_ENVIADO:        ({'PAGAMENTO_APROVADO'}, 'ENVIADO',
                            ['nota_fiscal', 'transportadora', 'codigo_rastreio', 'previsao_entrega'], None),
}

# --- Persistência ---

def iniciar_banco():
    global banco
    banco = criar_acesso(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dados', 'gateway.db'))
    with banco() as con:
        con.execute('''CREATE TABLE IF NOT EXISTS pedidos (
                           id TEXT PRIMARY KEY, cliente_id TEXT NOT NULL,
                           criado_em TEXT NOT NULL, dados TEXT NOT NULL)''')
        con.execute('CREATE INDEX IF NOT EXISTS idx_pedidos_cliente ON pedidos (cliente_id)')

def salvar_pedido(pedido):
    with banco() as con:
        con.execute('INSERT OR REPLACE INTO pedidos VALUES (?, ?, ?, ?)',
                    (pedido['id'], pedido['cliente_id'], pedido['criado_em'],
                     json.dumps(pedido, ensure_ascii=False)))

def buscar_pedido(pedido_id):
    with banco() as con:
        linha = con.execute('SELECT dados FROM pedidos WHERE id = ?', (pedido_id,)).fetchone()
    return json.loads(linha['dados']) if linha else None

def listar_pedidos(cliente_id):
    with banco() as con:
        linhas = con.execute('SELECT dados FROM pedidos WHERE cliente_id = ? ORDER BY criado_em DESC',
                             (cliente_id,)).fetchall()
    return [json.loads(linha['dados']) for linha in linhas]

def remover_pedido(pedido_id):
    with banco() as con:
        con.execute('DELETE FROM pedidos WHERE id = ?', (pedido_id,))

def mudar_status(pedido, status, extras=None):
    agora = agora_iso()
    pedido.update(extras or {})
    pedido['status'] = status
    pedido['atualizado_em'] = agora
    pedido['historico'].append({'status': status, 'mensagem': MENSAGENS_STATUS[status], 'em': agora})

# --- SSE: conexões abertas por cliente ---

conexoes_sse = {}       # cliente_id -> {queue.Queue, ...} (uma fila por aba conectada)
lock_sse = threading.Lock()

def enviar_sse(cliente_id, evento, dados):
    mensagem = f'event: {evento}\nid: {uuid.uuid4()}\ndata: {json.dumps(dados, ensure_ascii=False)}\n\n'
    with lock_sse:
        filas = list(conexoes_sse.get(cliente_id, ()))
    for fila in filas:
        try:
            fila.put_nowait(mensagem)
        except queue.Full:
            pass        # aba travada: descarta em vez de bloquear o consumidor
    return len(filas)

def notificar_pedido(pedido, origem):
    enviadas = enviar_sse(pedido['cliente_id'], 'pedido', {
        'origem':   origem,
        'mensagem': MENSAGENS_STATUS[pedido['status']],
        'pedido':   pedido,
    })
    log(f'SSE "{pedido["status"]}" do pedido {pedido["id"][:8]} -> {enviadas} conexão(ões) do cliente '
        f'{pedido["cliente_id"][:8]}')

# --- Consumo dos eventos dos microsserviços ---

def tratar_evento(payload, ctx):
    origens, novo_status, campos, motivo_exclusao = TRANSICOES[ctx.routing_key]
    pedido_id = payload.get('pedido_id')

    with lock_pedidos:
        pedido = buscar_pedido(pedido_id) if pedido_id else None
        if pedido is None:
            log(f'Pedido {pedido_id} desconhecido, evento "{ctx.routing_key}" ignorado.')
            return
        if pedido['status'] not in origens:
            log(f'Evento "{ctx.routing_key}" ignorado: pedido {pedido_id[:8]} está {pedido["status"]}.')
            return
        mudar_status(pedido, novo_status, {c: payload[c] for c in campos if c in payload})
        salvar_pedido(pedido)

    log(f'Pedido {pedido_id[:8]} -> {novo_status}')
    if motivo_exclusao:
        # Estoque indisponível ou pagamento recusado: exclui o pedido (o Estoque devolve a reserva)
        publicador.publicar(PEDIDO_EXCLUIDO, {
            'pedido_id': pedido_id,
            'motivo':    motivo_exclusao,
            'itens':     pedido['itens'],
        }, canal=ctx.canal)
        log(f'-> {PEDIDO_EXCLUIDO} (pedido {pedido_id[:8]}, {motivo_exclusao})')
    notificar_pedido(pedido, ctx.routing_key)

TRATADORES = {routing_key: tratar_evento for routing_key in TRANSICOES}

# --- REST: utilidades ---

@app.after_request
def cors(resposta):
    resposta.headers['Access-Control-Allow-Origin'] = config.CORS_ORIGEM
    resposta.headers['Access-Control-Allow-Headers'] = 'Content-Type'
    resposta.headers['Access-Control-Allow-Methods'] = 'GET, POST, DELETE, OPTIONS'
    return resposta

def erro(mensagem, status):
    return jsonify({'erro': mensagem}), status

def buscar_produtos(apenas_disponiveis):
    """Consulta o MS Estoque via REST. Devolve a lista ou None se ele estiver fora."""
    try:
        resposta = requests.get(f'{config.URL_ESTOQUE}/produtos', timeout=3,
                                params={'disponiveis': 'true'} if apenas_disponiveis else None)
        resposta.raise_for_status()
        return resposta.json()
    except requests.RequestException as e:
        log(f'[!] MS Estoque indisponível: {type(e).__name__}')
        return None

def publicar_seguro(routing_key, payload):
    """Publica fora do consumidor. Devolve False se o RabbitMQ estiver fora."""
    try:
        publicador.publicar(routing_key, payload)
        log(f'-> {routing_key}')
        return True
    except pika.exceptions.AMQPError as e:
        log(f'[!] Falha ao publicar "{routing_key}": {type(e).__name__}')
        return False

# --- REST: catálogo ---

@app.get('/api/produtos')
def rota_produtos():
    produtos = buscar_produtos(apenas_disponiveis=True)
    if produtos is None:
        return erro('MS Estoque indisponível no momento.', 503)
    return jsonify(produtos)

@app.get('/api/categorias')
def rota_categorias():
    return jsonify([{'id': cid, **dados} for cid, dados in CATEGORIAS.items()])

# --- REST: pedidos ---

@app.post('/api/pedidos')
def rota_criar_pedido():
    dados = request.get_json(silent=True) or {}
    cliente_id = str(dados.get('cliente_id') or '').strip()
    cliente_nome = str(dados.get('cliente_nome') or '').strip()[:60]
    itens_req = dados.get('itens')

    if not cliente_id or len(cliente_id) > 64:
        return erro('Informe o cliente_id.', 400)
    if not isinstance(itens_req, list) or not itens_req or len(itens_req) > MAX_ITENS:
        return erro(f'Informe de 1 a {MAX_ITENS} itens.', 400)

    quantidades = {}
    for item in itens_req:
        produto_id = item.get('produto_id') if isinstance(item, dict) else None
        quantidade = item.get('quantidade') if isinstance(item, dict) else None
        if not isinstance(produto_id, str) or isinstance(quantidade, bool) or not isinstance(quantidade, int) \
                or not 1 <= quantidade <= MAX_QUANTIDADE:
            return erro(f'Cada item precisa de produto_id e quantidade entre 1 e {MAX_QUANTIDADE}.', 400)
        quantidades[produto_id] = quantidades.get(produto_id, 0) + quantidade

    catalogo = buscar_produtos(apenas_disponiveis=False)
    if catalogo is None:
        return erro('MS Estoque indisponível no momento.', 503)
    catalogo = {p['id']: p for p in catalogo}

    itens = []
    for produto_id, quantidade in quantidades.items():
        produto = catalogo.get(produto_id)
        if produto is None:
            return erro(f'Produto {produto_id} não existe.', 400)
        itens.append({'produto_id': produto_id, 'nome': produto['nome'], 'icone': produto.get('icone'),
                      'quantidade': quantidade, 'preco_unitario': produto['preco']})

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

    # Salva antes de publicar: a resposta do Estoque pode chegar antes desta rota terminar
    with lock_pedidos:
        salvar_pedido(pedido)
    if not publicar_seguro(PEDIDO_CRIADO, {
        'pedido_id':   pedido['id'],
        'cliente_id':  cliente_id,
        'itens':       [{k: i[k] for k in ('produto_id', 'nome', 'quantidade', 'preco_unitario')} for i in itens],
        'valor_total': pedido['valor_total'],
        'criado_em':   agora,
    }):
        remover_pedido(pedido['id'])
        return erro('Serviço de mensageria indisponível. Tente novamente.', 503)

    log(f'Pedido {pedido["id"][:8]} criado por {cliente_nome or cliente_id[:8]} '
        f'(R$ {pedido["valor_total"]:.2f})')
    notificar_pedido(pedido, PEDIDO_CRIADO)
    return jsonify(pedido), 201

@app.get('/api/pedidos')
def rota_listar_pedidos():
    cliente_id = request.args.get('cliente_id', '').strip()
    if not cliente_id:
        return erro('Informe o parâmetro cliente_id.', 400)
    return jsonify(listar_pedidos(cliente_id))

@app.get('/api/pedidos/<pedido_id>')
def rota_obter_pedido(pedido_id):
    pedido = buscar_pedido(pedido_id)
    if pedido is None:
        return erro('Pedido não encontrado.', 404)
    return jsonify(pedido)

@app.delete('/api/pedidos/<pedido_id>')
def rota_cancelar_pedido(pedido_id):
    cliente_id = request.args.get('cliente_id', '').strip()
    if not cliente_id:
        return erro('Informe o parâmetro cliente_id.', 400)
    with lock_pedidos:
        pedido = buscar_pedido(pedido_id)
        if pedido is None:
            return erro('Pedido não encontrado.', 404)
        if cliente_id != pedido['cliente_id']:
            return erro('Este pedido pertence a outro cliente.', 403)
        if pedido['status'] not in CANCELAVEIS:
            return erro(f'Pedido {pedido["status"]} não pode mais ser cancelado.', 409)
        if not publicar_seguro(PEDIDO_EXCLUIDO, {'pedido_id': pedido_id, 'motivo': 'cancelado_pelo_cliente',
                                                 'itens': pedido['itens']}):
            return erro('Serviço de mensageria indisponível. Tente novamente.', 503)
        mudar_status(pedido, 'CANCELADO')
        salvar_pedido(pedido)

    log(f'Pedido {pedido_id[:8]} cancelado pelo cliente.')
    notificar_pedido(pedido, PEDIDO_EXCLUIDO)
    return jsonify(pedido)

# --- REST: interesse em promoções ---

def validar_interesse(email, categorias):
    if not REGEX_EMAIL.match(email):
        return 'Informe um e-mail válido.'
    invalidas = [c for c in categorias if c not in CATEGORIAS]
    if invalidas:
        return f'Categorias inválidas: {", ".join(map(str, invalidas))}.'
    return None

@app.post('/api/interesses')
def rota_registrar_interesse():
    dados = request.get_json(silent=True) or {}
    email = str(dados.get('email') or '').strip().lower()
    categorias = dados.get('categorias')
    if not isinstance(categorias, list) or not categorias:
        return erro('Selecione ao menos uma categoria.', 400)
    categorias = list(dict.fromkeys(categorias))
    problema = validar_interesse(email, categorias)
    if problema:
        return erro(problema, 400)

    if not publicar_seguro(INTERESSE_PROMOCAO, {'acao': 'registrar', 'email': email, 'categorias': categorias,
                                                'em': agora_iso()}):
        return erro('Serviço de mensageria indisponível. Tente novamente.', 503)
    return jsonify({'mensagem': f'Interesse registrado para {email}.', 'email': email,
                    'categorias': categorias}), 202

@app.delete('/api/interesses/<path:email>')
def rota_cancelar_interesse(email):
    email = email.strip().lower()
    categorias = [c for c in request.args.get('categorias', '').split(',') if c]
    problema = validar_interesse(email, categorias)
    if problema:
        return erro(problema, 400)

    if not publicar_seguro(INTERESSE_PROMOCAO, {'acao': 'cancelar', 'email': email, 'categorias': categorias,
                                                'em': agora_iso()}):
        return erro('Serviço de mensageria indisponível. Tente novamente.', 503)
    alvo = ', '.join(categorias) if categorias else 'todas as categorias'
    return jsonify({'mensagem': f'Interesse de {email} cancelado ({alvo}).', 'email': email,
                    'categorias': categorias}), 202

# --- SSE ---

@app.get('/api/eventos/<cliente_id>')
def rota_sse(cliente_id):
    fila = queue.Queue(maxsize=200)
    with lock_sse:
        conexoes_sse.setdefault(cliente_id, set()).add(fila)
        total = len(conexoes_sse[cliente_id])
    log(f'SSE conectado: cliente {cliente_id[:8]} ({total} aba(s))')

    def fluxo():
        try:
            yield 'retry: 3000\n\n'
            yield f'event: conectado\ndata: {json.dumps({"cliente_id": cliente_id, "em": agora_iso()})}\n\n'
            while True:
                try:
                    yield fila.get(timeout=15)
                except queue.Empty:
                    yield ': keep-alive\n\n'    # comentário SSE: detecta abas fechadas
        finally:
            with lock_sse:
                filas = conexoes_sse.get(cliente_id)
                if filas is not None:
                    filas.discard(fila)
                    if not filas:
                        del conexoes_sse[cliente_id]
            log(f'SSE desconectado: cliente {cliente_id[:8]}')

    return Response(fluxo(), mimetype='text/event-stream',
                    headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})

@app.get('/api/saude')
def rota_saude():
    with lock_sse:
        conexoes = sum(len(f) for f in conexoes_sse.values())
    return jsonify({'status': 'ok', 'conexoes_sse': conexoes})

# --- Função principal ---

def main():
    iniciar_banco()
    threading.Thread(target=consumir, daemon=True,
                     kwargs=dict(fila=FILA_GATEWAY, tratadores=TRATADORES, log=log, pasta_chaves='gateway')).start()
    log(f'API Gateway em http://{config.HOST_HTTP}:{config.PORTA_GATEWAY}/api')
    app.run(host=config.HOST_HTTP, port=config.PORTA_GATEWAY, threaded=True)

if __name__ == '__main__':
    main()
