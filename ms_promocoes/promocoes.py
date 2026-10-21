"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

MS Promoções
  - Consome interesse.promocao (registrar/cancelar) e persiste os e-mails e
    as categorias de interesse de cada consumidor.
  - Gera promoções aleatórias periodicamente (PROMO_INTERVALO) e:
      * publica cada uma, assinada, na exchange Promocoes (topic) com a
        routing key promocao.categoria.<categoria> (compatível com o Trab1);
      * identifica os e-mails interessados na categoria e dispara as
        notificações pela API externa de e-mail (Resend).
  - Rotas administrativas (demonstração):
      POST /promocoes/gerar  {"categoria": "games"}  gera uma promoção agora
      GET  /promocoes        últimas promoções e envios
      GET  /interesses       interesses cadastrados
"""

import html
import json
import os
import random
import re
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pika
from flask import Flask, jsonify, request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from comum import config
from comum.banco import criar_acesso
from comum.catalogo import CATEGORIAS, PRODUTOS_INICIAIS
from comum.log import criar_log
from comum.mensageria import FILA_PROMOCOES, INTERESSE_PROMOCAO, PREFIXO_PROMOCAO, Publicador, consumir
from comum.seguranca import agora_iso

from email_api import enviar_email, modo as modo_email

log = criar_log('Promoções')
app = Flask(__name__)
publicador = Publicador('promocoes')
banco = None
lock_geracao = threading.Lock()     # thread periódica x rota administrativa

REGEX_EMAIL = re.compile(r'^[^@\s]+@[^@\s]+\.[^@\s]+$')
DESCONTOS = [10, 15, 20, 25, 30, 40, 50]

# --- Persistência ---

def iniciar_banco():
    global banco
    banco = criar_acesso(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dados', 'promocoes.db'))
    with banco() as con:
        con.execute('''CREATE TABLE IF NOT EXISTS interesses (
                           email TEXT NOT NULL, categoria TEXT NOT NULL, criado_em TEXT NOT NULL,
                           PRIMARY KEY (email, categoria))''')
        con.execute('''CREATE TABLE IF NOT EXISTS promocoes (
                           id TEXT PRIMARY KEY, categoria TEXT NOT NULL, dados TEXT NOT NULL,
                           criada_em TEXT NOT NULL)''')
        con.execute('''CREATE TABLE IF NOT EXISTS envios (
                           id INTEGER PRIMARY KEY AUTOINCREMENT, promocao_id TEXT NOT NULL,
                           email TEXT NOT NULL, sucesso INTEGER NOT NULL, detalhe TEXT,
                           enviado_em TEXT NOT NULL)''')

# --- Evento interesse.promocao ---

def tratar_interesse(payload, ctx):
    acao = payload.get('acao')
    email = str(payload.get('email') or '').strip().lower()
    categorias = payload.get('categorias') or []
    if not REGEX_EMAIL.match(email) or not isinstance(categorias, list):
        log('interesse.promocao com e-mail/categorias inválidos, ignorado.')
        return
    categorias = [c for c in categorias if c in CATEGORIAS]

    with banco() as con:
        if acao == 'registrar':
            if not categorias:
                log(f'Interesse de {email} sem categorias válidas, ignorado.')
                return
            con.executemany('INSERT OR IGNORE INTO interesses VALUES (?, ?, ?)',
                            [(email, c, agora_iso()) for c in categorias])
            log(f'Interesse registrado: {email} -> {", ".join(categorias)}')
        elif acao == 'cancelar':
            if categorias:
                con.executemany('DELETE FROM interesses WHERE email = ? AND categoria = ?',
                                [(email, c) for c in categorias])
                log(f'Interesse cancelado: {email} -> {", ".join(categorias)}')
            else:
                con.execute('DELETE FROM interesses WHERE email = ?', (email,))
                log(f'Todos os interesses de {email} foram cancelados.')
        else:
            log(f'Ação de interesse desconhecida: {acao!r}')

# --- Geração de promoções ---

def formatar_reais(valor):
    return f'R$ {valor:,.2f}'.replace(',', '#').replace('.', ',').replace('#', '.')

def montar_email(promo):
    categoria = CATEGORIAS[promo['categoria']]
    nome = html.escape(promo['produto'])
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
      <h2 style="margin:8px 0 4px;text-align:center">{nome}</h2>
      <p style="text-align:center;color:#5b6675;margin:0 0 16px">{html.escape(promo["descricao"])}</p>
      <p style="text-align:center;margin:0">
        <span style="text-decoration:line-through;color:#8a94a3">{formatar_reais(promo["preco_original"])}</span>
        <strong style="font-size:22px;color:#e8336d;margin-left:8px">{formatar_reais(promo["preco_promocional"])}</strong>
      </p>
      <p style="text-align:center;margin:24px 0 8px">
        <a href="{html.escape(config.URL_FRONTEND)}" style="background:#3557d6;color:#fff;padding:12px 22px;
           border-radius:8px;text-decoration:none;font-weight:600">Ver na loja</a>
      </p>
      <p style="font-size:11px;color:#8a94a3;text-align:center;margin-top:20px">
        Você recebeu este e-mail porque se inscreveu em promoções de {html.escape(categoria["nome"])}.
        Para cancelar, use a aba Promoções da loja.</p>
    </div>
  </div>
</div>'''
    texto = (f'{promo["desconto_pct"]}% OFF em {promo["produto"]}: de {formatar_reais(promo["preco_original"])} '
             f'por {formatar_reais(promo["preco_promocional"])}. Acesse {config.URL_FRONTEND}')
    return assunto, corpo_html, texto

def gerar_promocao(categoria=None):
    """Cria uma promoção aleatória, publica no RabbitMQ e envia os e-mails."""
    candidatos = [p for p in PRODUTOS_INICIAIS if not categoria or p['categoria'] == categoria]
    produto = random.choice(candidatos)
    desconto = random.choice(DESCONTOS)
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
        'valida_ate':        (datetime.now(timezone.utc) + timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'criada_em':         agora_iso(),
    }

    with lock_geracao:
        with banco() as con:
            con.execute('INSERT INTO promocoes VALUES (?, ?, ?, ?)',
                        (promo['id'], promo['categoria'], json.dumps(promo, ensure_ascii=False), promo['criada_em']))
            emails = [linha['email'] for linha in
                      con.execute('SELECT email FROM interesses WHERE categoria = ? ORDER BY email',
                                  (promo['categoria'],))]
        log(f'Promoção gerada: {desconto}% OFF em "{produto["nome"]}" [{promo["categoria"]}] '
            f'-> {len(emails)} interessado(s)')

        routing_key = PREFIXO_PROMOCAO + promo['categoria']
        try:
            publicador.publicar(routing_key, promo)
            log(f'-> {routing_key} (exchange Promocoes)')
        except pika.exceptions.AMQPError as e:
            log(f'[!] Não foi possível publicar no RabbitMQ ({type(e).__name__}); os e-mails seguem.')

        assunto, corpo_html, texto = montar_email(promo)
        envios = []
        for email in emails:
            sucesso, detalhe = enviar_email(email, assunto, corpo_html, texto)
            envios.append({'email': email, 'sucesso': sucesso, 'detalhe': detalhe})
            log(f'   e-mail para {email}: {"OK" if sucesso else "FALHOU"} ({detalhe})')
            if modo_email() == 'Resend':
                time.sleep(0.6)     # limite do plano gratuito: 2 requisições/s
        with banco() as con:
            con.executemany('INSERT INTO envios (promocao_id, email, sucesso, detalhe, enviado_em) '
                            'VALUES (?, ?, ?, ?, ?)',
                            [(promo['id'], e['email'], int(e['sucesso']), e['detalhe'], agora_iso())
                             for e in envios])
    return promo, envios

def gerar_periodicamente():
    while True:
        time.sleep(config.PROMO_INTERVALO)
        try:
            gerar_promocao()
        except Exception as e:
            log(f'[!] Erro ao gerar promoção: {e}')

# --- Rotas administrativas ---

@app.post('/promocoes/gerar')
def rota_gerar():
    categoria = (request.get_json(silent=True) or {}).get('categoria') or request.args.get('categoria')
    if categoria and categoria not in CATEGORIAS:
        return jsonify({'erro': f'Categoria inválida. Use: {", ".join(CATEGORIAS)}'}), 400
    promo, envios = gerar_promocao(categoria)
    return jsonify({'promocao': promo, 'envios': envios, 'modo_email': modo_email()}), 201

@app.get('/promocoes')
def rota_listar_promocoes():
    with banco() as con:
        promos = [json.loads(l['dados']) for l in
                  con.execute('SELECT dados FROM promocoes ORDER BY criada_em DESC LIMIT 20')]
        for promo in promos:
            promo['envios'] = [dict(l) for l in con.execute(
                'SELECT email, sucesso, detalhe, enviado_em FROM envios WHERE promocao_id = ?', (promo['id'],))]
    return jsonify(promos)

@app.get('/interesses')
def rota_listar_interesses():
    with banco() as con:
        linhas = con.execute('SELECT email, categoria FROM interesses ORDER BY email, categoria').fetchall()
    agrupado = {}
    for linha in linhas:
        agrupado.setdefault(linha['email'], []).append(linha['categoria'])
    return jsonify(agrupado)

# --- Função principal ---

def main():
    iniciar_banco()
    threading.Thread(target=consumir, daemon=True,
                     kwargs=dict(fila=FILA_PROMOCOES, tratadores={INTERESSE_PROMOCAO: tratar_interesse},
                                 log=log, pasta_chaves='promocoes')).start()
    if config.PROMO_INTERVALO > 0:
        threading.Thread(target=gerar_periodicamente, daemon=True).start()
        log(f'Promoções automáticas a cada {config.PROMO_INTERVALO} s.')
    log(f'E-mail em modo {modo_email()}. Admin em http://{config.HOST_HTTP}:{config.PORTA_PROMOCOES}/promocoes')
    app.run(host=config.HOST_HTTP, port=config.PORTA_PROMOCOES, threaded=True)

if __name__ == '__main__':
    main()
