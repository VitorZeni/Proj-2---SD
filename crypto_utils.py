"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Funções compartilhadas de chaves, assinatura digital e envelope dos eventos.
"""

import json
import base64
import hashlib
import uuid
from datetime import datetime, timezone
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, padding, utils

# --- Constantes ---
PADDING = padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH)

# --- Chaves ---

def gerar_chaves(nome_servico, diretorio='keys'):
    """Gera um par de chaves RSA e salva em arquivos .pem."""
    chave_privada = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    chave_publica = chave_privada.public_key()

    with open(f'{diretorio}/{nome_servico}/private.pem', 'wb') as f:
        f.write(chave_privada.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption()
        ))

    with open(f'{diretorio}/{nome_servico}/public.pem', 'wb') as f:
        f.write(chave_publica.public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo
        ))

    print(f'Chaves geradas para {nome_servico}')

def carregar_chave_privada(caminho):
    """Carrega uma chave privada de um arquivo .pem."""
    with open(caminho, 'rb') as f:
        return serialization.load_pem_private_key(f.read(), password=None)

def carregar_chave_publica(caminho):
    """Carrega uma chave pública de um arquivo .pem."""
    with open(caminho, 'rb') as f:
        return serialization.load_pem_public_key(f.read())

# --- Assinatura digital ---

def gerar_hash(evento):
    """Gera o hash SHA-256 do evento, sem o campo Signature."""
    campos = {chave: valor for chave, valor in evento.items() if chave != 'Signature'}
    # sort_keys garante o mesmo JSON no produtor e no consumidor
    return hashlib.sha256(json.dumps(campos, sort_keys=True).encode()).digest()

def assinar(evento, chave_privada):
    """Assina o hash do evento (RSA) e retorna a assinatura em base64."""
    assinatura = chave_privada.sign(gerar_hash(evento), PADDING, utils.Prehashed(hashes.SHA256()))
    return base64.b64encode(assinatura).decode()

def verificar(evento, chave_publica):
    """Retorna True se a assinatura do evento for válida."""
    try:
        assinatura = base64.b64decode(evento['Signature'], validate=True)
        chave_publica.verify(assinatura, gerar_hash(evento), PADDING, utils.Prehashed(hashes.SHA256()))
        return True
    except Exception:
        return False

# --- Envelope dos eventos ---

def agora_iso():
    """Retorna a data e hora atuais (UTC) em formato ISO."""
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

def criar_evento(routing_key, produtor, payload, chave_privada):
    """Monta o evento {id, event, produtor, timestamp, payload, Signature} já assinado."""
    evento = {
        'id':        str(uuid.uuid4()),
        'event':     routing_key,
        'produtor':  produtor,
        'timestamp': agora_iso(),
        'payload':   payload,
    }
    evento['Signature'] = assinar(evento, chave_privada)
    return evento

def validar_evento(evento, routing_key, produtor, chave_publica):
    """
    Valida a estrutura, a origem e a assinatura de um evento.
    Retorna (payload, None) se for válido ou (None, motivo) se não for.
    """
    if not isinstance(evento, dict):
        return None, 'evento não é um objeto JSON'

    payload = evento.get('payload')
    if not isinstance(payload, dict):
        return None, 'campo "payload" ausente ou inválido'

    assinatura = evento.get('Signature')
    if not isinstance(assinatura, str) or not assinatura:
        return None, 'campo "Signature" ausente'

    # A assinatura cobre o evento inteiro: um payload não pode ser reaproveitado em outra routing key
    if evento.get('event') != routing_key:
        return None, f'evento assinado como "{evento.get("event")}" em outra routing key'

    if evento.get('produtor') != produtor:
        return None, f'produtor "{evento.get("produtor")}" não autorizado (esperado "{produtor}")'

    if not verificar(evento, chave_publica):
        return None, 'assinatura digital inválida'

    return payload, None
