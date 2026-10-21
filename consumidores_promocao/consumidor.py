"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Consumidores de promoções do Trab1 (opcionais no Trab2, onde as promoções
chegam por e-mail). Só falam com o RabbitMQ: criam a própria fila na exchange
Promocoes (topic), validam a assinatura do MS Promoções e exibem a promoção.

    python consumidores_promocao/consumidor.py C1   -> eletronicos e livros
    python consumidores_promocao/consumidor.py C2   -> todas as categorias
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from comum.catalogo import CATEGORIAS
from comum.log import criar_log
from comum.mensageria import EXCHANGE_PROMOCOES, PREFIXO_PROMOCAO, consumir

PERFIS = {
    'C1': [PREFIXO_PROMOCAO + 'eletronicos', PREFIXO_PROMOCAO + 'livros'],
    'C2': [PREFIXO_PROMOCAO + '*'],
}

def reais(valor):
    try:
        return f'R$ {float(valor):,.2f}'.translate(str.maketrans(',.', '.,'))
    except (TypeError, ValueError):
        return '?'

def exibir_promocao(promo, ctx):
    categoria = CATEGORIAS.get(promo.get('categoria'), {'nome': promo.get('categoria'), 'icone': '🏷️'})
    print(f'\n  ┌── {categoria["icone"]}  PROMOÇÃO [{ctx.routing_key}]')
    print(f'  │ {promo.get("desconto_pct")}% OFF em {promo.get("produto")}')
    print(f'  │ De {reais(promo.get("preco_original"))} por {reais(promo.get("preco_promocional"))}')
    print(f'  │ Categoria: {categoria["nome"]}   Válida até: {promo.get("valida_ate")}')
    print('  └' + '─' * 50 + '\n', flush=True)

def main():
    nome = (sys.argv[1] if len(sys.argv) > 1 else 'C1').upper()
    if nome not in PERFIS:
        print(f'Uso: python consumidor.py [{"|".join(PERFIS)}]')
        sys.exit(1)

    log = criar_log(f'Consumidor {nome}')
    log(f'Interesses: {", ".join(PERFIS[nome])}  (Ctrl+C para sair)')
    try:
        consumir(fila=f'Fila_{nome}', tratadores={'*': exibir_promocao}, log=log,
                 pasta_chaves='consumidores_promocao',
                 ligacoes_extras=[(EXCHANGE_PROMOCOES, padrao) for padrao in PERFIS[nome]])
    except KeyboardInterrupt:
        log('Encerrado.')

if __name__ == '__main__':
    main()
