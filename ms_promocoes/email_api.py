"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Integração com a API externa de e-mail (Resend, via REST).

Com RESEND_API_KEY definida, o e-mail é enviado de verdade
(POST https://api.resend.com/emails). Sem a chave, o envio é simulado:
o HTML é gravado em ms_promocoes/dados/caixa_de_saida/ para ser aberto no
navegador. Atenção: no plano gratuito do Resend, com o remetente
onboarding@resend.dev, só é possível enviar para o e-mail dono da conta.
"""

import os
import re
from datetime import datetime

import requests

from comum import config

URL_RESEND = 'https://api.resend.com/emails'
PASTA_SAIDA = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dados', 'caixa_de_saida')

def modo():
    return 'Resend' if config.RESEND_API_KEY else 'simulado'

def enviar_email(destinatario, assunto, html, texto):
    """Envia um e-mail. Devolve (sucesso, detalhe)."""
    if not config.RESEND_API_KEY:
        os.makedirs(PASTA_SAIDA, exist_ok=True)
        nome = f'{datetime.now():%Y%m%d_%H%M%S_%f}_{re.sub(r"[^A-Za-z0-9]+", "_", destinatario)}.html'
        with open(os.path.join(PASTA_SAIDA, nome), 'w', encoding='utf-8') as f:
            f.write(f'<!-- Para: {destinatario} | Assunto: {assunto} -->\n{html}')
        return True, f'simulado ({nome})'

    try:
        resposta = requests.post(URL_RESEND, timeout=10, headers={
            'Authorization': f'Bearer {config.RESEND_API_KEY}',
            'Content-Type':  'application/json',
        }, json={
            'from':    config.EMAIL_REMETENTE,
            'to':      [destinatario],
            'subject': assunto,
            'html':    html,
            'text':    texto,
        })
    except requests.RequestException as e:
        return False, f'falha de conexão com o Resend ({type(e).__name__})'

    if resposta.ok:
        return True, f'Resend id {resposta.json().get("id")}'
    return False, f'Resend HTTP {resposta.status_code}: {resposta.text[:200]}'
