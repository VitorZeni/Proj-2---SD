"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Estoque: persiste os produtos, reserva e devolve itens dos pedidos e expõe a lista de produtos.
"""

from flask import Flask, jsonify, request
import json
import sys
import os
import threading

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from banco_utils import abrir_banco
from catalogo import PRODUTOS_INICIAIS
from config import HOST_HTTP, PORTA_ESTOQUE
from crypto_utils import (carregar_chave_privada, carregar_chave_publica,
                          criar_evento, validar_evento, agora_iso)
from rabbit_utils import enviar_evento, consumir

# --- Configurações ---
FILA = 'Fila_Estoque'
BANCO = 'ms_estoque/dados/estoque.db'

chave_privada_estoque = carregar_chave_privada('keys/estoque/private.pem')
chave_publica_gateway = carregar_chave_publica('keys/estoque/public_gateway.pem')

app = Flask(__name__)
lock = threading.Lock()

# --- Banco de dados ---

def criar_tabelas():
    with abrir_banco(BANCO) as banco:
        banco.execute('''CREATE TABLE IF NOT EXISTS produtos (
                             id TEXT PRIMARY KEY, nome TEXT NOT NULL, descricao TEXT,
                             categoria TEXT NOT NULL, preco REAL NOT NULL,
                             quantidade INTEGER NOT NULL CHECK (quantidade >= 0), icone TEXT)''')
        banco.execute('''CREATE TABLE IF NOT EXISTS reservas (
                             pedido_id TEXT PRIMARY KEY, cliente_id TEXT, itens TEXT NOT NULL,
                             valor_total REAL NOT NULL, status TEXT NOT NULL,
                             criado_em TEXT NOT NULL, atualizado_em TEXT NOT NULL)''')

        if banco.execute('SELECT COUNT(*) FROM produtos').fetchone()[0] == 0:
            banco.executemany('INSERT INTO produtos (id, nome, descricao, categoria, preco, quantidade, icone) '
                              'VALUES (:id, :nome, :descricao, :categoria, :preco, :quantidade, :icone)',
                              PRODUTOS_INICIAIS)
            print(f'[Estoque] Banco criado com {len(PRODUTOS_INICIAIS)} produtos.')

# --- Rotas REST (consumidas pelo API Gateway) ---

@app.get('/produtos')
def listar_produtos():
    sql = 'SELECT * FROM produtos'
    filtros = []
    parametros = []

    if request.args.get('disponiveis', '').lower() == 'true':
        filtros.append('quantidade > 0')
    if request.args.get('categoria'):
        filtros.append('categoria = ?')
        parametros.append(request.args['categoria'])
    if filtros:
        sql += ' WHERE ' + ' AND '.join(filtros)

    with abrir_banco(BANCO) as banco:
        produtos = [dict(linha) for linha in banco.execute(sql + ' ORDER BY categoria, nome', parametros)]
    return jsonify(produtos)

@app.get('/produtos/<produto_id>')
def obter_produto(produto_id):
    with abrir_banco(BANCO) as banco:
        produto = banco.execute('SELECT * FROM produtos WHERE id = ?', (produto_id,)).fetchone()

    if produto is None:
        return jsonify({'erro': 'Produto não encontrado'}), 404
    return jsonify(dict(produto))

# --- Publicação ---

def publicar(ch, routing_key, payload):
    """Assina e publica um evento."""
    evento = criar_evento(routing_key, 'estoque', payload, chave_privada_estoque)
    enviar_evento(routing_key, evento, ch)
    print(f'[Estoque] Publicado "{routing_key}" para o pedido {str(payload.get("pedido_id"))[:8]}')

def publicar_estoque_ok(ch, reserva):
    payload = {
        'pedido_id':   reserva['pedido_id'],
        'cliente_id':  reserva['cliente_id'],
        'itens':       reserva['itens'],
        'valor_total': reserva['valor_total'],
    }
    publicar(ch, 'pedido.estoque_ok', payload)

# --- Processamento dos eventos ---

def agrupar_itens(itens):
    """Soma as quantidades por produto. Retorna None se o formato for inválido."""
    if not isinstance(itens, list) or not itens:
        return None

    solicitados = {}
    for item in itens:
        if not isinstance(item, dict):
            return None
        produto_id = item.get('produto_id')
        quantidade = item.get('quantidade')
        if not isinstance(produto_id, str) or type(quantidade) is not int or quantidade <= 0:
            return None
        solicitados[produto_id] = solicitados.get(produto_id, 0) + quantidade
    return solicitados

def reservar_pedido(ch, payload):
    pedido_id = payload.get('pedido_id')
    cliente_id = payload.get('cliente_id')
    solicitados = agrupar_itens(payload.get('itens'))
    reserva = None
    motivo = None
    faltando = []

    with lock, abrir_banco(BANCO) as banco:
        # Mensagem reentregue: repete a resposta sem baixar o estoque de novo
        existente = banco.execute('SELECT * FROM reservas WHERE pedido_id = ?', (pedido_id,)).fetchone()
        if existente is not None:
            print(f'[Estoque] Pedido {str(pedido_id)[:8]} já processado ({existente["status"]}).')
            if existente['status'] == 'RESERVADA':
                publicar_estoque_ok(ch, dict(existente, itens=json.loads(existente['itens'])))
            return

        if not pedido_id or solicitados is None:
            motivo = 'Pedido com formato inválido'
        else:
            # 1. Verifica a disponibilidade de todos os produtos
            produtos = {}
            for produto_id, quantidade in solicitados.items():
                produto = banco.execute('SELECT * FROM produtos WHERE id = ?', (produto_id,)).fetchone()
                disponivel = produto['quantidade'] if produto else 0
                if disponivel < quantidade:
                    faltando.append({
                        'produto_id': produto_id,
                        'nome':       produto['nome'] if produto else produto_id,
                        'solicitado': quantidade,
                        'disponivel': disponivel,
                    })
                produtos[produto_id] = produto

            if faltando:
                motivo = 'Quantidade insuficiente em estoque'
            else:
                # 2. Baixa o estoque e registra a reserva na mesma transação
                itens = []
                for produto_id, quantidade in solicitados.items():
                    banco.execute('UPDATE produtos SET quantidade = quantidade - ? WHERE id = ?',
                                  (quantidade, produto_id))
                    itens.append({
                        'produto_id':     produto_id,
                        'nome':           produtos[produto_id]['nome'],
                        'quantidade':     quantidade,
                        'preco_unitario': produtos[produto_id]['preco'],
                    })

                valor_total = round(sum(i['quantidade'] * i['preco_unitario'] for i in itens), 2)
                agora = agora_iso()
                banco.execute('INSERT INTO reservas VALUES (?, ?, ?, ?, ?, ?, ?)',
                              (pedido_id, cliente_id, json.dumps(itens), valor_total, 'RESERVADA', agora, agora))
                reserva = {'pedido_id': pedido_id, 'cliente_id': cliente_id,
                           'itens': itens, 'valor_total': valor_total}

    # 3. Publica o resultado
    if reserva:
        publicar_estoque_ok(ch, reserva)
    else:
        print(f'[Estoque] Pedido {str(pedido_id)[:8]} não atendido: {motivo}.')
        payload = {
            'pedido_id':           pedido_id,
            'cliente_id':          cliente_id,
            'motivo':              motivo,
            'itens_indisponiveis': faltando,
        }
        publicar(ch, 'estoque.indisponivel', payload)

def devolver_estoque(payload):
    pedido_id = payload.get('pedido_id')

    with lock, abrir_banco(BANCO) as banco:
        reserva = banco.execute("SELECT * FROM reservas WHERE pedido_id = ? AND status = 'RESERVADA'",
                                (pedido_id,)).fetchone()
        if reserva is None:
            print(f'[Estoque] Pedido {str(pedido_id)[:8]} excluído sem reserva: nada a devolver.')
            return

        for item in json.loads(reserva['itens']):
            banco.execute('UPDATE produtos SET quantidade = quantidade + ? WHERE id = ?',
                          (item['quantidade'], item['produto_id']))
        banco.execute("UPDATE reservas SET status = 'DEVOLVIDA', atualizado_em = ? WHERE pedido_id = ?",
                      (agora_iso(), pedido_id))

    print(f'[Estoque] Itens do pedido {pedido_id[:8]} devolvidos ({payload.get("motivo")}).')

def processar_evento(ch, method, properties, body):
    try:
        try:
            evento = json.loads(body)
        except Exception:
            print('[Estoque] Mensagem com JSON inválido descartada.')
            return

        # 1. Valida a assinatura do Gateway
        payload, erro = validar_evento(evento, method.routing_key, 'gateway', chave_publica_gateway)
        if erro:
            print(f'[Estoque] Evento descartado: {erro}.')
            return

        # 2. Reserva ou devolve os itens
        if method.routing_key == 'pedido.criado':
            reservar_pedido(ch, payload)
        elif method.routing_key == 'pedido.excluido':
            devolver_estoque(payload)

    except Exception as e:
        print(f'[Estoque] Erro ao processar evento: {e}')
    finally:
        # Confirma só depois de processar: se o serviço cair antes, o evento é reentregue
        ch.basic_ack(delivery_tag=method.delivery_tag)

# --- Função principal ---

def main():
    criar_tabelas()

    thread_consumo = threading.Thread(target=consumir, args=(FILA, processar_evento), daemon=True)
    thread_consumo.start()

    print(f'[Estoque] API REST em http://{HOST_HTTP}:{PORTA_ESTOQUE}/produtos')
    app.run(host=HOST_HTTP, port=PORTA_ESTOQUE, threaded=True)

if __name__ == '__main__':
    main()
