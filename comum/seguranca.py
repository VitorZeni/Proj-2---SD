"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Chaves RSA, assinatura digital e envelope dos eventos trafegados no RabbitMQ.

Envelope (formato único em todo o sistema):
    {
      "id":        "<uuid do evento>",
      "event":     "pedido.criado",          # routing key
      "produtor":  "gateway",                # serviço que assinou
      "timestamp": "2026-10-21T12:00:00Z",
      "payload":   { ... },
      "Signature": "<base64 RSA-PSS sobre SHA-256>"
    }

A assinatura cobre TODOS os campos do envelope (exceto a própria Signature),
não só o payload. Assim um payload legítimo não pode ser reaproveitado em
outra routing key (ex.: trocar pagamento.recusado por pagamento.aprovado).
"""

import base64
import glob
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa, utils

from .config import RAIZ

# Serviço -> pasta onde ficam suas chaves (<pasta>/chaves/)
PASTAS_SERVICOS = {
    'gateway':   'ms_gateway',
    'estoque':   'ms_estoque',
    'pagamento': 'ms_pagamento',
    'entrega':   'ms_entrega',
    'promocoes': 'ms_promocoes',
}

PADDING = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH)

# --- Chaves ---

def gerar_par_chaves():
    """Gera um par RSA 2048 e devolve (privada_pem, publica_pem) em bytes."""
    chave_privada = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    privada_pem = chave_privada.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    publica_pem = chave_privada.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return privada_pem, publica_pem

def pasta_chaves(pasta):
    return os.path.join(RAIZ, pasta, 'chaves')

def carregar_chave_privada(servico):
    caminho = os.path.join(pasta_chaves(PASTAS_SERVICOS[servico]), 'privada.pem')
    with open(caminho, 'rb') as f:
        return serialization.load_pem_private_key(f.read(), password=None)

def carregar_chaves_publicas(pasta):
    """Lê <pasta>/chaves/publicas/*.pem e devolve {servico: chave_publica}."""
    chaves = {}
    for caminho in glob.glob(os.path.join(pasta_chaves(pasta), 'publicas', '*.pem')):
        servico = os.path.splitext(os.path.basename(caminho))[0]
        with open(caminho, 'rb') as f:
            chaves[servico] = serialization.load_pem_public_key(f.read())
    return chaves

# --- Assinatura digital ---

def conteudo_canonico(envelope):
    """Serializa o envelope sem a Signature, sempre com a mesma ordem de chaves."""
    campos = {k: v for k, v in envelope.items() if k != 'Signature'}
    return json.dumps(campos, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode('utf-8')

def gerar_hash(envelope):
    """Passo 1: hash SHA-256 do conteúdo do evento."""
    return hashlib.sha256(conteudo_canonico(envelope)).digest()

def assinar(envelope, chave_privada):
    """Passo 2: assina o hash com a chave privada do produtor (RSA-PSS)."""
    assinatura = chave_privada.sign(gerar_hash(envelope), PADDING, utils.Prehashed(hashes.SHA256()))
    return base64.b64encode(assinatura).decode()

def verificar(envelope, chave_publica):
    """Recalcula o hash e confere a assinatura com a chave pública do produtor."""
    try:
        assinatura = base64.b64decode(envelope['Signature'], validate=True)
        chave_publica.verify(assinatura, gerar_hash(envelope), PADDING, utils.Prehashed(hashes.SHA256()))
        return True
    except (InvalidSignature, ValueError, TypeError, KeyError):
        return False

# --- Envelope ---

def agora_iso():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

def criar_envelope(evento, produtor, payload, chave_privada):
    """Monta o envelope e inclui a assinatura no campo Signature (passo 3)."""
    envelope = {
        'id':        str(uuid.uuid4()),
        'event':     evento,
        'produtor':  produtor,
        'timestamp': agora_iso(),
        'payload':   payload,
    }
    envelope['Signature'] = assinar(envelope, chave_privada)
    return envelope

def validar_envelope(envelope, routing_key, produtor_esperado, chaves_publicas):
    """
    Valida estrutura, origem e assinatura. Nunca lança exceção.
    Retorna (payload, None) se o evento for válido ou (None, motivo).
    """
    if not isinstance(envelope, dict):
        return None, 'evento não é um objeto JSON'
    if not isinstance(envelope.get('payload'), dict):
        return None, 'campo "payload" ausente ou inválido'
    if not isinstance(envelope.get('Signature'), str) or not envelope['Signature']:
        return None, 'campo "Signature" ausente'
    if envelope.get('event') != routing_key:
        return None, f'routing key "{routing_key}" diferente do evento assinado "{envelope.get("event")}"'
    if produtor_esperado is None:
        return None, f'nenhum produtor autorizado para "{routing_key}"'
    if envelope.get('produtor') != produtor_esperado:
        return None, f'produtor "{envelope.get("produtor")}" não autorizado (esperado "{produtor_esperado}")'

    chave_publica = chaves_publicas.get(produtor_esperado)
    if chave_publica is None:
        return None, f'chave pública de "{produtor_esperado}" não encontrada'
    if not verificar(envelope, chave_publica):
        return None, 'assinatura digital inválida'

    return envelope['payload'], None
