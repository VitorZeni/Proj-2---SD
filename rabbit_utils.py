"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Funções compartilhadas de conexão, publicação e consumo no RabbitMQ.
"""

import pika
import json
import time

from config import RABBITMQ_HOST

# --- Configurações ---
EXCHANGE_ECOMMERCE = 'eCommerce'
EXCHANGE_PROMOCOES = 'Promocoes'

# Filas dos microsserviços: fila -> routing keys na exchange eCommerce
FILAS = {
    'Fila_Gateway':   ['pedido.estoque_ok', 'estoque.indisponivel', 'pagamento.link_gerado',
                       'pagamento.aprovado', 'pagamento.recusado', 'pedido.enviado'],
    'Fila_Estoque':   ['pedido.criado', 'pedido.excluido'],
    'Fila_Pagamento': ['pedido.estoque_ok', 'pedido.excluido'],
    'Fila_Entrega':   ['pagamento.aprovado'],
    'Fila_Promocoes': ['interesse.promocao'],
}

# --- Conexão ---

def conectar():
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=60))

def declarar_filas(canal):
    """Declara as exchanges e as filas. Assim nenhum evento se perde pela ordem de inicialização."""
    canal.exchange_declare(exchange=EXCHANGE_ECOMMERCE, exchange_type='direct', durable=True)
    canal.exchange_declare(exchange=EXCHANGE_PROMOCOES, exchange_type='topic', durable=True)

    for fila, routing_keys in FILAS.items():
        canal.queue_declare(queue=fila, durable=True)
        for routing_key in routing_keys:
            canal.queue_bind(exchange=EXCHANGE_ECOMMERCE, queue=fila, routing_key=routing_key)

# --- Publicação ---

def enviar_evento(routing_key, evento, ch=None):
    """Envia um evento já assinado. Sem canal (rotas HTTP e threads), abre uma conexão só para isso."""
    exchange = EXCHANGE_PROMOCOES if routing_key.startswith('promocao.') else EXCHANGE_ECOMMERCE
    propriedades = pika.BasicProperties(delivery_mode=2)    # Mensagem persistente

    if ch is not None:
        ch.basic_publish(exchange=exchange, routing_key=routing_key, body=json.dumps(evento),
                         properties=propriedades)
        return

    # Uma conexão longa cairia por falta de heartbeat, e o pika não pode ser compartilhado entre threads
    conexao = conectar()
    try:
        canal = conexao.channel()
        declarar_filas(canal)
        canal.basic_publish(exchange=exchange, routing_key=routing_key, body=json.dumps(evento),
                            properties=propriedades)
    finally:
        conexao.close()

# --- Consumo ---

def consumir(fila, callback, routing_keys_promocoes=()):
    """Consome a fila para sempre e reconecta se o RabbitMQ cair."""
    while True:
        try:
            conexao = conectar()
            canal = conexao.channel()
            declarar_filas(canal)

            # Filas dos consumidores de promoções (C1 e C2)
            if routing_keys_promocoes:
                canal.queue_declare(queue=fila, durable=True)
            for routing_key in routing_keys_promocoes:
                canal.queue_bind(exchange=EXCHANGE_PROMOCOES, queue=fila, routing_key=routing_key)

            canal.basic_qos(prefetch_count=1)
            canal.basic_consume(queue=fila, on_message_callback=callback)
            print(f'[RabbitMQ] Aguardando eventos em "{fila}"...')
            canal.start_consuming()
        except pika.exceptions.AMQPError as e:
            print(f'[RabbitMQ] Sem conexão ({type(e).__name__}). Nova tentativa em 5 s...')
            time.sleep(5)
