"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Configurações compartilhadas. Todos os valores podem ser sobrescritos por
variáveis de ambiente ou pelo arquivo .env na raiz do projeto.
"""

import os

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def _carregar_env(caminho):
    """Lê um arquivo .env simples (CHAVE=valor) sem sobrescrever o ambiente."""
    if not os.path.exists(caminho):
        return
    with open(caminho, encoding='utf-8') as f:
        for linha in f:
            linha = linha.strip()
            if not linha or linha.startswith('#') or '=' not in linha:
                continue
            chave, valor = linha.split('=', 1)
            os.environ.setdefault(chave.strip(), valor.strip().strip('"').strip("'"))

def _int(nome, padrao):
    try:
        return int(os.environ.get(nome, padrao))
    except ValueError:
        return padrao

_carregar_env(os.path.join(RAIZ, '.env'))

# --- RabbitMQ ---
RABBITMQ_HOST = os.environ.get('RABBITMQ_HOST', 'localhost')
RABBITMQ_PORTA = _int('RABBITMQ_PORTA', 5672)

# --- Portas HTTP ---
# Os serviços escutam só em 127.0.0.1. As URLs também usam 127.0.0.1: no
# Windows, "localhost" tenta primeiro ::1 e cada conexão recusada custa ~2 s.
HOST_HTTP = os.environ.get('HOST_HTTP', '127.0.0.1')
PORTA_GATEWAY = _int('PORTA_GATEWAY', 5000)
PORTA_ESTOQUE = _int('PORTA_ESTOQUE', 5001)
PORTA_PAGAMENTO = _int('PORTA_PAGAMENTO', 5002)
PORTA_PROMOCOES = _int('PORTA_PROMOCOES', 5004)
PORTA_MOCK_PAGAMENTO = _int('PORTA_MOCK_PAGAMENTO', 5005)

# --- URLs ---
URL_ESTOQUE = os.environ.get('URL_ESTOQUE', f'http://127.0.0.1:{PORTA_ESTOQUE}')
URL_MOCK_PAGAMENTO = os.environ.get('URL_MOCK_PAGAMENTO', f'http://127.0.0.1:{PORTA_MOCK_PAGAMENTO}')
URL_WEBHOOK_PAGAMENTO = os.environ.get('URL_WEBHOOK_PAGAMENTO',
                                       f'http://127.0.0.1:{PORTA_PAGAMENTO}/webhook/pagamento')
URL_FRONTEND = os.environ.get('URL_FRONTEND', 'http://127.0.0.1:3000')
CORS_ORIGEM = os.environ.get('CORS_ORIGEM', '*')

# --- Webhook (segredo compartilhado entre Mock de Pagamento e MS Pagamento) ---
WEBHOOK_SEGREDO = os.environ.get('WEBHOOK_SEGREDO', 'segredo-compartilhado-do-mock')

# --- API externa de e-mail (Resend). Sem chave, os e-mails são simulados. ---
RESEND_API_KEY = os.environ.get('RESEND_API_KEY', '')
EMAIL_REMETENTE = os.environ.get('EMAIL_REMETENTE', 'Loja SD <onboarding@resend.dev>')

# --- Simulações ---
PROMO_INTERVALO = _int('PROMO_INTERVALO', 60)    # segundos entre promoções automáticas (0 = desliga)
ENTREGA_ATRASO = _int('ENTREGA_ATRASO', 4)       # segundos para "emitir a NF e despachar"
