"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Gera os pares de chaves RSA dos serviços e distribui as chaves públicas.
"""

import sys
import os
import shutil

# Permite importar o crypto_utils da raiz do projeto
raiz_projeto = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, raiz_projeto)
os.chdir(raiz_projeto)

from crypto_utils import gerar_chaves

SERVICOS = ['gateway', 'estoque', 'pagamento', 'entrega', 'promocoes']

for servico in SERVICOS:
    os.makedirs(f'keys/{servico}', exist_ok=True)
    gerar_chaves(servico, 'keys')

# Cada serviço guarda, na sua pasta, as chaves públicas dos demais
for servico in SERVICOS:
    for outro in SERVICOS:
        if outro != servico:
            shutil.copy(f'keys/{outro}/public.pem', f'keys/{servico}/public_{outro}.pem')

# Os consumidores C1 e C2 só precisam validar as promoções
os.makedirs('keys/cliente', exist_ok=True)
shutil.copy('keys/promocoes/public.pem', 'keys/cliente/public_promocoes.pem')

print('Todas as chaves foram geradas com sucesso.')
