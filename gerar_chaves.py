"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Gera um par RSA para cada microsserviço e distribui as chaves públicas:

    <pasta do serviço>/chaves/privada.pem            só o próprio serviço
    <pasta do serviço>/chaves/publicas/<servico>.pem  de TODOS os serviços

Os consumidores de promoções (C1/C2) recebem apenas as chaves públicas.
"""

import glob
import os

import comum.log  # noqa: F401  (terminal em UTF-8)
from comum.config import RAIZ
from comum.seguranca import PASTAS_SERVICOS, gerar_par_chaves, pasta_chaves

PASTAS_SO_PUBLICAS = ['consumidores_promocao']

def main():
    publicas = {}
    for servico, pasta in PASTAS_SERVICOS.items():
        privada_pem, publica_pem = gerar_par_chaves()
        os.makedirs(pasta_chaves(pasta), exist_ok=True)
        with open(os.path.join(pasta_chaves(pasta), 'privada.pem'), 'wb') as f:
            f.write(privada_pem)
        publicas[servico] = publica_pem
        print(f'Par de chaves gerado para {servico:<10} -> {pasta}/chaves/privada.pem')

    for pasta in list(PASTAS_SERVICOS.values()) + PASTAS_SO_PUBLICAS:
        destino = os.path.join(pasta_chaves(pasta), 'publicas')
        os.makedirs(destino, exist_ok=True)
        for antiga in glob.glob(os.path.join(destino, '*.pem')):
            os.remove(antiga)
        for servico, publica_pem in publicas.items():
            with open(os.path.join(destino, f'{servico}.pem'), 'wb') as f:
                f.write(publica_pem)
        print(f'Chaves públicas copiadas para {pasta}/chaves/publicas/')

    print('Todas as chaves foram geradas. Reinicie os serviços que estiverem rodando.')

if __name__ == '__main__':
    os.chdir(RAIZ)
    main()
