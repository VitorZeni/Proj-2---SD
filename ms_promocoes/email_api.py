"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Envio de e-mails pela API externa Resend. Sem chave, grava o e-mail em um arquivo .html.
"""

import requests
import os
import re
from datetime import datetime

from config import RESEND_API_KEY, EMAIL_REMETENTE

# --- Configurações ---
URL_RESEND = 'https://api.resend.com/emails'
PASTA_SAIDA = 'ms_promocoes/dados/caixa_de_saida'

def modo_email():
    return 'Resend' if RESEND_API_KEY else 'simulado'

def enviar_email(destinatario, assunto, corpo_html, texto):
    """Envia um e-mail. Retorna (sucesso, detalhe)."""
    if not RESEND_API_KEY:
        os.makedirs(PASTA_SAIDA, exist_ok=True)
        nome = f'{datetime.now():%Y%m%d_%H%M%S_%f}_{re.sub(r"[^A-Za-z0-9]+", "_", destinatario)}.html'
        with open(f'{PASTA_SAIDA}/{nome}', 'w', encoding='utf-8') as f:
            f.write(f'<!-- Para: {destinatario} | Assunto: {assunto} -->\n{corpo_html}')
        return True, f'simulado ({nome})'

    dados = {
        'from':    EMAIL_REMETENTE,
        'to':      [destinatario],
        'subject': assunto,
        'html':    corpo_html,
        'text':    texto,
    }
    try:
        resposta = requests.post(URL_RESEND, json=dados, timeout=10,
                                 headers={'Authorization': f'Bearer {RESEND_API_KEY}'})
    except requests.RequestException as e:
        return False, f'falha de conexão com o Resend ({type(e).__name__})'

    if resposta.ok:
        return True, f'Resend id {resposta.json().get("id")}'
    return False, f'Resend HTTP {resposta.status_code}: {resposta.text[:200]}'
