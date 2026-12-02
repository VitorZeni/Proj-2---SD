"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Cliente: consumidores C1 e C2 do Trab1, recebem e exibem as promoções das categorias de interesse.
"""

import json
import sys
import os

# Permite importar os utilitários da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from catalogo import CATEGORIAS
from crypto_utils import carregar_chave_publica, validar_evento
from rabbit_utils import consumir

# --- Configurações ---
NOME_CLIENTE = sys.argv[1].upper() if len(sys.argv) > 1 else 'C1'     # Também define o nome da fila

# C1: categorias A e B / C2: todas as categorias
INTERESSES = {
    'C1': ['promocao.categoria.eletronicos', 'promocao.categoria.livros'],
    'C2': ['promocao.categoria.*'],
}

chave_publica_promocoes = carregar_chave_publica('keys/cliente/public_promocoes.pem')

# --- Funções utilitárias ---

def formatar_preco(valor):
    try:
        return f'R$ {float(valor):,.2f}'.translate(str.maketrans(',.', '.,'))
    except (TypeError, ValueError):
        return str(valor)

# --- Exibição das promoções ---

def exibir_promocao(ch, method, properties, body):
    try:
        try:
            evento = json.loads(body)
        except Exception:
            print(f'[{NOME_CLIENTE}] Mensagem com JSON inválido descartada.')
            return

        promo, erro = validar_evento(evento, method.routing_key, 'promocoes', chave_publica_promocoes)
        if erro:
            print(f'[{NOME_CLIENTE}] Evento descartado: {erro}.')
            return

        categoria = CATEGORIAS.get(promo.get('categoria'), {'nome': promo.get('categoria')})
        print(f'\n── Nova promoção [{method.routing_key}] ──')
        print(f'  Promoção : {promo.get("desconto_pct")}% OFF em {promo.get("produto")}')
        print(f'  Categoria: {categoria["nome"]}')
        print(f'  Preço    : de {formatar_preco(promo.get("preco_original"))} '
              f'por {formatar_preco(promo.get("preco_promocional"))}')
        print(f'  Validade : {promo.get("valida_ate")}\n')

    except Exception as e:
        print(f'[{NOME_CLIENTE}] Erro ao processar evento: {e}')
    finally:
        ch.basic_ack(delivery_tag=method.delivery_tag)

# --- Função principal ---

def main():
    if NOME_CLIENTE not in INTERESSES:
        print('Uso: python cliente/cliente.py [C1|C2]')
        sys.exit(1)

    print('╔══════════════════════════════════════╗')
    print('║   CLIENTE DE PROMOÇÕES               ║')
    print('╚══════════════════════════════════════╝')
    print(f'  Perfil    : {NOME_CLIENTE}')
    print(f'  Interesses: {", ".join(INTERESSES[NOME_CLIENTE])}')
    print('  Aguardando promoções... (Ctrl+C para sair)\n')

    try:
        consumir(f'Fila_{NOME_CLIENTE}', exibir_promocao, INTERESSES[NOME_CLIENTE])
    except KeyboardInterrupt:
        print('\nCliente encerrado.')

if __name__ == '__main__':
    main()
