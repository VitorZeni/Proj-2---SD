"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Configurações compartilhadas. Os valores podem vir do ambiente ou do arquivo .env.
"""

import os

# --- Arquivo .env ---

def carregar_env(caminho):
    """Lê as linhas CHAVE=valor do .env, sem sobrescrever o ambiente."""
    if not os.path.exists(caminho):
        return

    with open(caminho, encoding='utf-8') as f:
        for linha in f:
            linha = linha.strip()
            if linha and not linha.startswith('#') and '=' in linha:
                chave, valor = linha.split('=', 1)
                os.environ.setdefault(chave.strip(), valor.strip().strip('"').strip("'"))

carregar_env(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env'))

# --- RabbitMQ ---
RABBITMQ_HOST = os.environ.get('RABBITMQ_HOST', 'localhost')

# --- Portas e URLs ---
# Usa 127.0.0.1: no Windows, "localhost" tenta antes o IPv6 e perde cerca de 2 s por conexão
HOST_HTTP = '127.0.0.1'
PORTA_GATEWAY = 5000
PORTA_ESTOQUE = 5001
PORTA_PAGAMENTO = 5002
PORTA_PROMOCOES = 5004
PORTA_MOCK = 5005

URL_ESTOQUE = f'http://{HOST_HTTP}:{PORTA_ESTOQUE}'
URL_WEBHOOK = f'http://{HOST_HTTP}:{PORTA_PAGAMENTO}/webhook/pagamento'
URL_MOCK = f'http://{HOST_HTTP}:{PORTA_MOCK}'
URL_FRONTEND = 'http://127.0.0.1:3000'

# --- Webhook ---
WEBHOOK_SEGREDO = os.environ.get('WEBHOOK_SEGREDO', 'segredo-compartilhado-do-mock')

# --- E-mail (sem chave, os e-mails são simulados) ---
RESEND_API_KEY = os.environ.get('RESEND_API_KEY', '')
EMAIL_REMETENTE = os.environ.get('EMAIL_REMETENTE', 'Loja SD <onboarding@resend.dev>')

# --- Simulações ---
PROMO_INTERVALO = int(os.environ.get('PROMO_INTERVALO', 60))    # Segundos entre promoções (0 desliga)
ENTREGA_ATRASO = int(os.environ.get('ENTREGA_ATRASO', 4))       # Segundos para emitir a NF e despachar
