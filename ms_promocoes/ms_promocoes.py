"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Promoções: guarda os interesses, gera promoções aleatórias e avisa os interessados por e-mail.
"""

import pika
from flask import Flask, jsonify, request
import html
import json
import sys
import os
import random
import re
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from banco_utils import abrir_banco
from catalogo import CATEGORIAS, PRODUTOS_INICIAIS
from config import HOST_HTTP, PORTA_PROMOCOES, PROMO_INTERVALO, URL_FRONTEND
from crypto_utils import (carregar_chave_privada, carregar_chave_publica,
                          criar_evento, validar_evento, agora_iso)
from email_api import enviar_email, modo_email
from rabbit_utils import enviar_evento, consumir

# --- Configurações ---
FILA = 'Fila_Promocoes'
BANCO = 'ms_promocoes/dados/promocoes.db'
REGEX_EMAIL = re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
DESCONTOS = [10, 15, 20, 25, 30, 40, 50]

chave_privada_promocoes = carregar_chave_privada('keys/promocoes/private.pem')
chave_publica_gateway = carregar_chave_publica('keys/promocoes/public_gateway.pem')

app = Flask(__name__)
lock = threading.Lock()

# --- Banco de dados ---

def criar_tabelas():
    with abrir_banco(BANCO) as banco:
        banco.execute('''CREATE TABLE IF NOT EXISTS interesses (
                             email TEXT NOT NULL, categoria TEXT NOT NULL, criado_em TEXT NOT NULL,
                             PRIMARY KEY (email, categoria))''')
        banco.execute('''CREATE TABLE IF NOT EXISTS promocoes (
                             id TEXT PRIMARY KEY, categoria TEXT NOT NULL, dados TEXT NOT NULL,
                             criada_em TEXT NOT NULL)''')
        banco.execute('''CREATE TABLE IF NOT EXISTS envios (
                             id INTEGER PRIMARY KEY AUTOINCREMENT, promocao_id TEXT NOT NULL,
                             email TEXT NOT NULL, sucesso INTEGER NOT NULL, detalhe TEXT,
                             enviado_em TEXT NOT NULL)''')

# --- Processamento dos interesses ---

def atualizar_interesse(payload):
    acao = payload.get('acao')
    email = str(payload.get('email') or '').strip().lower()
    categorias = payload.get('categorias') or []
    if not REGEX_EMAIL.match(email) or not isinstance(categorias, list):
        print('[Promoções] Evento descartado: e-mail ou categorias inválidos.')
        return

    categorias = [categoria for categoria in categorias if categoria in CATEGORIAS]

    with abrir_banco(BANCO) as banco:
        if acao == 'registrar':
            if not categorias:
                print(f'[Promoções] Interesse de {email} sem categorias válidas, ignorado.')
                return
            banco.executemany('INSERT OR IGNORE INTO interesses VALUES (?, ?, ?)',
                              [(email, categoria, agora_iso()) for categoria in categorias])
            print(f'[Promoções] Interesse registrado: {email} -> {", ".join(categorias)}')

        elif acao == 'cancelar':
            # Sem categorias, cancela todas
            if categorias:
                banco.executemany('DELETE FROM interesses WHERE email = ? AND categoria = ?',
                                  [(email, categoria) for categoria in categorias])
                print(f'[Promoções] Interesse cancelado: {email} -> {", ".join(categorias)}')
            else:
                banco.execute('DELETE FROM interesses WHERE email = ?', (email,))
                print(f'[Promoções] Todos os interesses de {email} foram cancelados.')

        else:
            print(f'[Promoções] Evento descartado: ação "{acao}" desconhecida.')

def processar_evento(ch, method, properties, body):
    try:
        try:
            evento = json.loads(body)
        except Exception:
            print('[Promoções] Mensagem com JSON inválido descartada.')
            return

        # 1. Valida a assinatura do Gateway
        payload, erro = validar_evento(evento, method.routing_key, 'gateway', chave_publica_gateway)
        if erro:
            print(f'[Promoções] Evento descartado: {erro}.')
            return

        # 2. Registra ou cancela o interesse
        atualizar_interesse(payload)

    except Exception as e:
        print(f'[Promoções] Erro ao processar evento: {e}')
    finally:
        # Confirma só depois de processar: se o serviço cair antes, o evento é reentregue
        ch.basic_ack(delivery_tag=method.delivery_tag)

# --- Geração das promoções ---

def formatar_preco(valor):
    return f'R$ {valor:,.2f}'.translate(str.maketrans(',.', '.,'))

def montar_email(promo):
    """Retorna (assunto, corpo em HTML, corpo em texto) do e-mail da promoção."""
    categoria = CATEGORIAS[promo['categoria']]
    assunto = f'{promo["desconto_pct"]}% OFF em {promo["produto"]} | Loja SD'
    corpo_html = f'''<div style="font-family:Segoe UI,Roboto,Arial,sans-serif;background:#f3f5f9;padding:24px">
  <div style="max-width:480px;margin:auto;background:#fff;border-radius:14px;overflow:hidden;
              box-shadow:0 4px 18px rgba(0,0,0,.08)">
    <div style="background:linear-gradient(135deg,#ff6a3d,#e8336d);color:#fff;padding:20px 24px">
      <div style="font-size:13px;opacity:.9">{categoria["icone"]} Promoção em {html.escape(categoria["nome"])}</div>
      <div style="font-size:24px;font-weight:700;margin-top:4px">{promo["desconto_pct"]}% OFF</div>
    </div>
    <div style="padding:24px;color:#1c2430">
      <div style="font-size:40px;text-align:center">{promo["icone"]}</div>
      <h2 style="margin:8px 0 4px;text-align:center">{html.escape(promo["produto"])}</h2>
      <p style="text-align:center;color:#5b6675;margin:0 0 16px">{html.escape(promo["descricao"])}</p>
      <p style="text-align:center;margin:0">
        <span style="text-decoration:line-through;color:#8a94a3">{formatar_preco(promo["preco_original"])}</span>
        <strong style="font-size:22px;color:#e8336d;margin-left:8px">{formatar_preco(promo["preco_promocional"])}</strong>
      </p>
      <p style="text-align:center;margin:24px 0 8px">
        <a href="{html.escape(URL_FRONTEND)}" style="background:#3557d6;color:#fff;padding:12px 22px;
           border-radius:8px;text-decoration:none;font-weight:600">Ver na loja</a>
      </p>
      <p style="font-size:11px;color:#8a94a3;text-align:center;margin-top:20px">
        Você recebeu este e-mail porque se inscreveu em promoções de {html.escape(categoria["nome"])}.
        Para cancelar, use a aba Promoções da loja.</p>
    </div>
  </div>
</div>'''
    texto = (f'{promo["desconto_pct"]}% OFF em {promo["produto"]}: de {formatar_preco(promo["preco_original"])} '
             f'por {formatar_preco(promo["preco_promocional"])}. Acesse {URL_FRONTEND}')
    return assunto, corpo_html, texto

def gerar_promocao(categoria=None):
    """Cria uma promoção aleatória, publica no RabbitMQ e envia os e-mails."""
    candidatos = [p for p in PRODUTOS_INICIAIS if not categoria or p['categoria'] == categoria]
    produto = random.choice(candidatos)
    desconto = random.choice(DESCONTOS)
    validade = datetime.now(timezone.utc) + timedelta(days=1)
    promo = {
        'id':                str(uuid.uuid4()),
        'produto_id':        produto['id'],
        'produto':           produto['nome'],
        'descricao':         produto['descricao'],
        'icone':             produto['icone'],
        'categoria':         produto['categoria'],
        'preco_original':    produto['preco'],
        'preco_promocional': round(produto['preco'] * (100 - desconto) / 100, 2),
        'desconto_pct':      desconto,
        'valida_ate':        validade.strftime('%Y-%m-%dT%H:%M:%SZ'),
        'criada_em':         agora_iso(),
    }

    with lock:
        # 1. Registra a promoção e busca os interessados
        with abrir_banco(BANCO) as banco:
            banco.execute('INSERT INTO promocoes VALUES (?, ?, ?, ?)',
                          (promo['id'], promo['categoria'], json.dumps(promo), promo['criada_em']))
            linhas = banco.execute('SELECT email FROM interesses WHERE categoria = ? ORDER BY email',
                                   (promo['categoria'],)).fetchall()
        emails = [linha['email'] for linha in linhas]
        print(f'[Promoções] {desconto}% OFF em "{produto["nome"]}" [{promo["categoria"]}]: '
              f'{len(emails)} interessado(s)')

        # 2. Assina e publica na exchange Promocoes
        routing_key = f'promocao.categoria.{promo["categoria"]}'
        try:
            enviar_evento(routing_key, criar_evento(routing_key, 'promocoes', promo, chave_privada_promocoes))
            print(f'[Promoções] Publicado "{routing_key}"')
        except pika.exceptions.AMQPError as e:
            print(f'[Promoções] Falha ao publicar no RabbitMQ ({type(e).__name__}). Os e-mails serão enviados.')

        # 3. Envia os e-mails
        assunto, corpo_html, texto = montar_email(promo)
        envios = []
        for email in emails:
            sucesso, detalhe = enviar_email(email, assunto, corpo_html, texto)
            envios.append({'email': email, 'sucesso': sucesso, 'detalhe': detalhe})
            print(f'[Promoções] E-mail para {email}: {"enviado" if sucesso else "falhou"} ({detalhe})')
            if modo_email() == 'Resend':
                time.sleep(0.6)     # Limite do plano gratuito: 2 requisições/s

        with abrir_banco(BANCO) as banco:
            banco.executemany('INSERT INTO envios (promocao_id, email, sucesso, detalhe, enviado_em) '
                              'VALUES (?, ?, ?, ?, ?)',
                              [(promo['id'], e['email'], int(e['sucesso']), e['detalhe'], agora_iso())
                               for e in envios])
    return promo, envios

def gerar_periodicamente():
    while True:
        time.sleep(PROMO_INTERVALO)
        try:
            gerar_promocao()
        except Exception as e:
            print(f'[Promoções] Erro ao gerar promoção: {e}')

# --- Rotas administrativas (demonstração) ---

@app.post('/promocoes/gerar')
def gerar_agora():
    categoria = (request.get_json(silent=True) or {}).get('categoria') or request.args.get('categoria')
    if categoria and categoria not in CATEGORIAS:
        return jsonify({'erro': f'Categoria inválida. Use: {", ".join(CATEGORIAS)}'}), 400

    promo, envios = gerar_promocao(categoria)
    return jsonify({'promocao': promo, 'envios': envios, 'modo_email': modo_email()}), 201

@app.get('/promocoes')
def listar_promocoes():
    with abrir_banco(BANCO) as banco:
        linhas = banco.execute('SELECT dados FROM promocoes ORDER BY criada_em DESC LIMIT 20').fetchall()
        promocoes = [json.loads(linha['dados']) for linha in linhas]
        for promo in promocoes:
            envios = banco.execute('SELECT email, sucesso, detalhe, enviado_em FROM envios WHERE promocao_id = ?',
                                   (promo['id'],)).fetchall()
            promo['envios'] = [dict(envio) for envio in envios]
    return jsonify(promocoes)

@app.get('/interesses')
def listar_interesses():
    with abrir_banco(BANCO) as banco:
        linhas = banco.execute('SELECT email, categoria FROM interesses ORDER BY email, categoria').fetchall()

    interesses = {}
    for linha in linhas:
        interesses.setdefault(linha['email'], []).append(linha['categoria'])
    return jsonify(interesses)

# --- Função principal ---

def main():
    criar_tabelas()

    thread_consumo = threading.Thread(target=consumir, args=(FILA, processar_evento), daemon=True)
    thread_consumo.start()

    if PROMO_INTERVALO > 0:
        threading.Thread(target=gerar_periodicamente, daemon=True).start()
        print(f'[Promoções] Gerando uma promoção a cada {PROMO_INTERVALO} s.')

    print(f'[Promoções] E-mail em modo {modo_email()}. Rotas em http://{HOST_HTTP}:{PORTA_PROMOCOES}/promocoes')
    app.run(host=HOST_HTTP, port=PORTA_PROMOCOES, threaded=True)

if __name__ == '__main__':
    main()
