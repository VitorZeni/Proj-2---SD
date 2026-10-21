"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Topologia do RabbitMQ, publicação de eventos assinados e laço de consumo
com validação de assinatura e reconexão automática.
"""

import json
import time
import traceback

import pika

from . import config
from .seguranca import (PASTAS_SERVICOS, carregar_chave_privada, carregar_chaves_publicas,
                        criar_envelope, validar_envelope)

# --- Exchanges ---
EXCHANGE_ECOMMERCE = 'eCommerce'      # direct: fluxo dos pedidos e interesses
EXCHANGE_PROMOCOES = 'Promocoes'      # topic: promocao.categoria.<categoria>

# --- Routing keys ---
PEDIDO_CRIADO = 'pedido.criado'
PEDIDO_EXCLUIDO = 'pedido.excluido'
PEDIDO_ESTOQUE_OK = 'pedido.estoque_ok'
ESTOQUE_INDISPONIVEL = 'estoque.indisponivel'
PAGAMENTO_LINK_GERADO = 'pagamento.link_gerado'
PAGAMENTO_APROVADO = 'pagamento.aprovado'
PAGAMENTO_RECUSADO = 'pagamento.recusado'
PEDIDO_ENVIADO = 'pedido.enviado'
INTERESSE_PROMOCAO = 'interesse.promocao'
PREFIXO_PROMOCAO = 'promocao.categoria.'

# Único serviço autorizado a publicar cada evento. O consumidor valida a
# assinatura com a chave pública DESTE serviço, e não com a que o evento diz ter.
PRODUTORES = {
    PEDIDO_CRIADO:         'gateway',
    PEDIDO_EXCLUIDO:       'gateway',
    INTERESSE_PROMOCAO:    'gateway',
    PEDIDO_ESTOQUE_OK:     'estoque',
    ESTOQUE_INDISPONIVEL:  'estoque',
    PAGAMENTO_LINK_GERADO: 'pagamento',
    PAGAMENTO_APROVADO:    'pagamento',
    PAGAMENTO_RECUSADO:    'pagamento',
    PEDIDO_ENVIADO:        'entrega',
}

def produtor_esperado(routing_key):
    if routing_key.startswith(PREFIXO_PROMOCAO):
        return 'promocoes'
    return PRODUTORES.get(routing_key)

def exchange_do_evento(routing_key):
    return EXCHANGE_PROMOCOES if routing_key.startswith(PREFIXO_PROMOCAO) else EXCHANGE_ECOMMERCE

# --- Filas dos microsserviços (duráveis, uma por consumidor) ---
FILA_GATEWAY = 'Fila_Gateway'
FILA_ESTOQUE = 'Fila_Estoque'
FILA_PAGAMENTO = 'Fila_Pagamento'
FILA_ENTREGA = 'Fila_Entrega'
FILA_PROMOCOES = 'Fila_Promocoes'

TOPOLOGIA = {
    FILA_GATEWAY:   [PEDIDO_ESTOQUE_OK, ESTOQUE_INDISPONIVEL, PAGAMENTO_LINK_GERADO,
                     PAGAMENTO_APROVADO, PAGAMENTO_RECUSADO, PEDIDO_ENVIADO],
    FILA_ESTOQUE:   [PEDIDO_CRIADO, PEDIDO_EXCLUIDO],
    FILA_PAGAMENTO: [PEDIDO_ESTOQUE_OK, PEDIDO_EXCLUIDO],
    FILA_ENTREGA:   [PAGAMENTO_APROVADO],
    FILA_PROMOCOES: [INTERESSE_PROMOCAO],
}

def conectar():
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=config.RABBITMQ_HOST, port=config.RABBITMQ_PORTA,
        heartbeat=60, blocked_connection_timeout=30))

def declarar_topologia(canal):
    """
    Declara exchanges, filas e bindings. É idempotente e todo serviço chama ao
    conectar: assim nenhuma mensagem se perde por ordem de inicialização (a fila
    do destinatário já existe mesmo que ele ainda não tenha subido).
    """
    canal.exchange_declare(exchange=EXCHANGE_ECOMMERCE, exchange_type='direct', durable=True)
    canal.exchange_declare(exchange=EXCHANGE_PROMOCOES, exchange_type='topic', durable=True)
    for fila, routing_keys in TOPOLOGIA.items():
        canal.queue_declare(queue=fila, durable=True)
        for routing_key in routing_keys:
            canal.queue_bind(exchange=EXCHANGE_ECOMMERCE, queue=fila, routing_key=routing_key)

# --- Publicação ---

class Publicador:
    """Assina com a chave privada do serviço e publica no RabbitMQ."""

    def __init__(self, servico):
        self.servico = servico
        self.chave_privada = carregar_chave_privada(servico)

    def publicar(self, routing_key, payload, canal=None):
        """
        Publica um evento assinado. Dentro de um callback de consumo, passe o
        canal recebido. Fora dele (rotas HTTP, threads), uma conexão curta é
        aberta: uma conexão longa ociosa cairia por falta de heartbeat, e o
        BlockingConnection do pika não pode ser compartilhado entre threads.
        Lança pika.exceptions.AMQPError se o broker estiver fora.
        """
        envelope = criar_envelope(routing_key, self.servico, payload, self.chave_privada)
        corpo = json.dumps(envelope, ensure_ascii=False).encode('utf-8')
        propriedades = pika.BasicProperties(content_type='application/json', delivery_mode=2,
                                            message_id=envelope['id'], app_id=self.servico)
        exchange = exchange_do_evento(routing_key)

        if canal is not None:
            canal.basic_publish(exchange=exchange, routing_key=routing_key, body=corpo, properties=propriedades)
        else:
            conexao = conectar()
            try:
                canal_temp = conexao.channel()
                declarar_topologia(canal_temp)
                canal_temp.basic_publish(exchange=exchange, routing_key=routing_key, body=corpo,
                                         properties=propriedades)
            finally:
                conexao.close()
        return envelope

# --- Consumo ---

class Contexto:
    """Informações entregues aos tratadores de eventos."""

    def __init__(self, canal, envelope, routing_key):
        self.canal = canal
        self.envelope = envelope
        self.routing_key = routing_key

def consumir(fila, tratadores, log, pasta_chaves, ligacoes_extras=None):
    """
    Consome a fila para sempre, reconectando se o RabbitMQ cair.

    tratadores:      {routing_key: funcao(payload, contexto)}; a chave '*'
                     atende qualquer routing key sem tratador específico.
    pasta_chaves:    pasta (ou nome de serviço) com chaves/publicas/*.pem.
    ligacoes_extras: [(exchange, padrao)] para filas fora da TOPOLOGIA.
    """
    pasta = PASTAS_SERVICOS.get(pasta_chaves, pasta_chaves)
    chaves_publicas = carregar_chaves_publicas(pasta)

    def callback(canal, metodo, propriedades, corpo):
        routing_key = metodo.routing_key
        try:
            envelope = json.loads(corpo)
        except ValueError:
            log(f'[x] Evento "{routing_key}" DESCARTADO: JSON inválido.')
            canal.basic_ack(metodo.delivery_tag)
            return

        # Valida a assinatura antes de qualquer processamento
        payload, erro = validar_envelope(envelope, routing_key, produtor_esperado(routing_key), chaves_publicas)
        if erro:
            log(f'[x] Evento "{routing_key}" DESCARTADO: {erro}.')
            canal.basic_ack(metodo.delivery_tag)
            return

        tratador = tratadores.get(routing_key) or tratadores.get('*')
        if tratador is None:
            log(f'[!] Sem tratador para "{routing_key}", evento ignorado.')
            canal.basic_ack(metodo.delivery_tag)
            return

        log(f'<- {routing_key} (assinatura de "{envelope["produtor"]}" válida)')
        try:
            tratador(payload, Contexto(canal, envelope, routing_key))
            canal.basic_ack(metodo.delivery_tag)
        except pika.exceptions.AMQPError:
            raise   # conexão caiu: a mensagem não confirmada será reentregue
        except Exception:
            log(f'[!] Erro ao tratar "{routing_key}", evento descartado:\n{traceback.format_exc()}')
            canal.basic_nack(metodo.delivery_tag, requeue=False)

    while True:
        try:
            conexao = conectar()
            canal = conexao.channel()
            declarar_topologia(canal)
            for exchange, padrao in ligacoes_extras or []:
                canal.queue_declare(queue=fila, durable=True)
                canal.queue_bind(exchange=exchange, queue=fila, routing_key=padrao)
            canal.basic_qos(prefetch_count=1)
            canal.basic_consume(queue=fila, on_message_callback=callback)
            log(f'Consumindo a fila "{fila}".')
            canal.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            log('RabbitMQ indisponível. Nova tentativa em 5 s...')
            time.sleep(5)
        except pika.exceptions.AMQPError as e:
            log(f'Conexão com o RabbitMQ perdida ({type(e).__name__}). Reconectando em 5 s...')
            time.sleep(5)
