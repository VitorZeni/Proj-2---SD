"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Estoque
  - Persiste os produtos e as reservas no SQLite (dados/estoque.db).
  - REST: GET /produtos e GET /produtos/<id>, consultados pelo API Gateway.
  - Consome pedido.criado: reserva/baixa o estoque e publica
    pedido.estoque_ok ou estoque.indisponivel.
  - Consome pedido.excluido: devolve ao estoque os itens reservados.
"""

import json
import os
import sys
import threading

from flask import Flask, jsonify, request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from comum import config
from comum.banco import criar_acesso
from comum.catalogo import PRODUTOS_INICIAIS
from comum.log import criar_log
from comum.mensageria import (ESTOQUE_INDISPONIVEL, FILA_ESTOQUE, PEDIDO_CRIADO, PEDIDO_ESTOQUE_OK,
                              PEDIDO_EXCLUIDO, Publicador, consumir)
from comum.seguranca import agora_iso

log = criar_log('Estoque')
app = Flask(__name__)
publicador = Publicador('estoque')
banco = None
lock_estoque = threading.Lock()     # serializa reserva/devolução entre threads

# --- Persistência ---

def iniciar_banco():
    global banco
    banco = criar_acesso(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dados', 'estoque.db'))
    with banco() as con:
        con.execute('''CREATE TABLE IF NOT EXISTS produtos (
                           id TEXT PRIMARY KEY, nome TEXT NOT NULL, descricao TEXT,
                           categoria TEXT NOT NULL, preco REAL NOT NULL,
                           quantidade INTEGER NOT NULL CHECK (quantidade >= 0), icone TEXT)''')
        con.execute('''CREATE TABLE IF NOT EXISTS reservas (
                           pedido_id TEXT PRIMARY KEY, cliente_id TEXT, itens TEXT NOT NULL,
                           valor_total REAL NOT NULL, status TEXT NOT NULL,
                           criado_em TEXT NOT NULL, atualizado_em TEXT NOT NULL)''')
        if con.execute('SELECT COUNT(*) FROM produtos').fetchone()[0] == 0:
            con.executemany(
                'INSERT INTO produtos (id, nome, descricao, categoria, preco, quantidade, icone) '
                'VALUES (:id, :nome, :descricao, :categoria, :preco, :quantidade, :icone)',
                PRODUTOS_INICIAIS)
            log(f'Banco populado com {len(PRODUTOS_INICIAIS)} produtos iniciais.')

# --- API REST (consumida pelo API Gateway) ---

@app.get('/produtos')
def listar_produtos():
    sql = 'SELECT * FROM produtos'
    filtros, parametros = [], []
    if request.args.get('disponiveis', '').lower() in ('1', 'true', 'sim'):
        filtros.append('quantidade > 0')
    if request.args.get('categoria'):
        filtros.append('categoria = ?')
        parametros.append(request.args['categoria'])
    if filtros:
        sql += ' WHERE ' + ' AND '.join(filtros)
    with banco() as con:
        produtos = [dict(linha) for linha in con.execute(sql + ' ORDER BY categoria, nome', parametros)]
    return jsonify(produtos)

@app.get('/produtos/<produto_id>')
def obter_produto(produto_id):
    with banco() as con:
        linha = con.execute('SELECT * FROM produtos WHERE id = ?', (produto_id,)).fetchone()
    if linha is None:
        return jsonify({'erro': 'Produto não encontrado'}), 404
    return jsonify(dict(linha))

# --- Eventos ---

def agrupar_itens(itens):
    """Soma as quantidades por produto. Devolve None se o formato for inválido."""
    if not isinstance(itens, list) or not itens:
        return None
    solicitados = {}
    for item in itens:
        if not isinstance(item, dict):
            return None
        produto_id, quantidade = item.get('produto_id'), item.get('quantidade')
        if not isinstance(produto_id, str) or isinstance(quantidade, bool) \
                or not isinstance(quantidade, int) or quantidade <= 0:
            return None
        solicitados[produto_id] = solicitados.get(produto_id, 0) + quantidade
    return solicitados

def publicar_estoque_ok(reserva, ctx):
    publicador.publicar(PEDIDO_ESTOQUE_OK, {
        'pedido_id':   reserva['pedido_id'],
        'cliente_id':  reserva['cliente_id'],
        'itens':       reserva['itens'],
        'valor_total': reserva['valor_total'],
    }, canal=ctx.canal)
    log(f'-> {PEDIDO_ESTOQUE_OK} (pedido {reserva["pedido_id"][:8]}, R$ {reserva["valor_total"]:.2f})')

def tratar_pedido_criado(payload, ctx):
    pedido_id = payload.get('pedido_id')
    cliente_id = payload.get('cliente_id')
    solicitados = agrupar_itens(payload.get('itens'))

    indisponiveis, motivo, reserva = [], None, None
    with lock_estoque, banco() as con:
        existente = con.execute('SELECT * FROM reservas WHERE pedido_id = ?', (pedido_id,)).fetchone()
        if existente is not None:
            # Reentrega da mensagem: só repete a resposta, sem baixar o estoque de novo
            log(f'Pedido {str(pedido_id)[:8]} já processado ({existente["status"]}).')
            if existente['status'] == 'RESERVADA':
                reserva = dict(existente, itens=json.loads(existente['itens']))
                publicar_estoque_ok(reserva, ctx)
            return

        if not pedido_id or solicitados is None:
            motivo = 'Pedido com formato inválido'
        else:
            produtos = {}
            for produto_id, quantidade in solicitados.items():
                linha = con.execute('SELECT * FROM produtos WHERE id = ?', (produto_id,)).fetchone()
                disponivel = linha['quantidade'] if linha else 0
                if disponivel < quantidade:
                    indisponiveis.append({'produto_id': produto_id,
                                          'nome': linha['nome'] if linha else produto_id,
                                          'solicitado': quantidade, 'disponivel': disponivel})
                produtos[produto_id] = linha
            if indisponiveis:
                motivo = 'Quantidade insuficiente em estoque'
            else:
                # Todos disponíveis: baixa o estoque e registra a reserva na mesma transação
                itens = []
                for produto_id, quantidade in solicitados.items():
                    con.execute('UPDATE produtos SET quantidade = quantidade - ? WHERE id = ?',
                                (quantidade, produto_id))
                    itens.append({'produto_id': produto_id, 'nome': produtos[produto_id]['nome'],
                                  'quantidade': quantidade, 'preco_unitario': produtos[produto_id]['preco']})
                valor_total = round(sum(i['quantidade'] * i['preco_unitario'] for i in itens), 2)
                agora = agora_iso()
                con.execute('INSERT INTO reservas VALUES (?, ?, ?, ?, ?, ?, ?)',
                            (pedido_id, cliente_id, json.dumps(itens, ensure_ascii=False),
                             valor_total, 'RESERVADA', agora, agora))
                reserva = {'pedido_id': pedido_id, 'cliente_id': cliente_id,
                           'itens': itens, 'valor_total': valor_total}

    if reserva:
        log(f'Reserva feita para o pedido {pedido_id[:8]}: ' +
            ', '.join(f'{i["quantidade"]}x {i["nome"]}' for i in reserva['itens']))
        publicar_estoque_ok(reserva, ctx)
    else:
        publicador.publicar(ESTOQUE_INDISPONIVEL, {
            'pedido_id':          pedido_id,
            'cliente_id':         cliente_id,
            'motivo':             motivo,
            'itens_indisponiveis': indisponiveis,
        }, canal=ctx.canal)
        log(f'-> {ESTOQUE_INDISPONIVEL} (pedido {str(pedido_id)[:8]}: {motivo})')

def tratar_pedido_excluido(payload, ctx):
    pedido_id = payload.get('pedido_id')
    with lock_estoque, banco() as con:
        linha = con.execute("SELECT * FROM reservas WHERE pedido_id = ? AND status = 'RESERVADA'",
                            (pedido_id,)).fetchone()
        if linha is None:
            log(f'Pedido {str(pedido_id)[:8]} excluído sem reserva ativa: nada a devolver.')
            return
        itens = json.loads(linha['itens'])
        for item in itens:
            con.execute('UPDATE produtos SET quantidade = quantidade + ? WHERE id = ?',
                        (item['quantidade'], item['produto_id']))
        con.execute("UPDATE reservas SET status = 'DEVOLVIDA', atualizado_em = ? WHERE pedido_id = ?",
                    (agora_iso(), pedido_id))
    log(f'Estoque devolvido (pedido {pedido_id[:8]}, motivo: {payload.get("motivo", "?")}): ' +
        ', '.join(f'{i["quantidade"]}x {i["nome"]}' for i in itens))

TRATADORES = {
    PEDIDO_CRIADO:   tratar_pedido_criado,
    PEDIDO_EXCLUIDO: tratar_pedido_excluido,
}

# --- Função principal ---

def main():
    iniciar_banco()
    threading.Thread(target=consumir, daemon=True,
                     kwargs=dict(fila=FILA_ESTOQUE, tratadores=TRATADORES, log=log, pasta_chaves='estoque')).start()
    log(f'API REST em http://{config.HOST_HTTP}:{config.PORTA_ESTOQUE}/produtos')
    app.run(host=config.HOST_HTTP, port=config.PORTA_ESTOQUE, threaded=True)

if __name__ == '__main__':
    main()
