"""
TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
BSI
Disciplina: Sistemas Distribuídos
Professora: Ana Cristina Barreiras Kochem Vendramin

Aluno: Vitor Chiuco Zeni

Dados estáticos: categorias e carga inicial do estoque.
O MS Estoque usa a lista apenas para popular o banco na primeira execução;
depois disso, o banco do MS Estoque é a fonte da verdade.
O MS Promoções usa a mesma lista para sortear produtos em promoção.
"""

# Categorias = sufixo das routing keys promocao.categoria.<id>
CATEGORIAS = {
    'eletronicos': {'nome': 'Eletrônicos', 'icone': '💻'},
    'livros':      {'nome': 'Livros',      'icone': '📚'},
    'games':       {'nome': 'Games',       'icone': '🎮'},
    'casa':        {'nome': 'Casa',        'icone': '🏠'},
}

PRODUTOS_INICIAIS = [
    {'id': 'P001', 'nome': 'Notebook Ultra 14"', 'categoria': 'eletronicos', 'preco': 4299.90, 'quantidade': 8,
     'icone': '💻', 'descricao': 'Intel Core i7, 16 GB RAM, SSD 512 GB.'},
    {'id': 'P002', 'nome': 'Fone Bluetooth ANC', 'categoria': 'eletronicos', 'preco': 599.00, 'quantidade': 15,
     'icone': '🎧', 'descricao': 'Cancelamento ativo de ruído, 30 h de bateria.'},
    {'id': 'P003', 'nome': 'Smartphone X12', 'categoria': 'eletronicos', 'preco': 2799.00, 'quantidade': 5,
     'icone': '📱', 'descricao': 'Tela AMOLED 6,5", 256 GB.'},
    {'id': 'P004', 'nome': 'Monitor 27" 4K', 'categoria': 'eletronicos', 'preco': 1899.90, 'quantidade': 2,
     'icone': '🖥️', 'descricao': 'IPS, 60 Hz, HDR10.'},
    {'id': 'P005', 'nome': 'Sistemas Distribuídos', 'categoria': 'livros', 'preco': 289.00, 'quantidade': 10,
     'icone': '📘', 'descricao': 'Conceitos e projeto — edição em português.'},
    {'id': 'P006', 'nome': 'Código Limpo', 'categoria': 'livros', 'preco': 99.90, 'quantidade': 12,
     'icone': '📗', 'descricao': 'Habilidades práticas do software ágil.'},
    {'id': 'P007', 'nome': 'O Senhor dos Anéis', 'categoria': 'livros', 'preco': 149.90, 'quantidade': 6,
     'icone': '📙', 'descricao': 'Volume único, capa dura.'},
    {'id': 'P008', 'nome': 'Console NextGen', 'categoria': 'games', 'preco': 3999.00, 'quantidade': 1,
     'icone': '🎮', 'descricao': 'Edição limitada — última unidade!'},
    {'id': 'P009', 'nome': 'Controle sem fio', 'categoria': 'games', 'preco': 399.90, 'quantidade': 20,
     'icone': '🕹️', 'descricao': 'Vibração háptica e gatilhos adaptáveis.'},
    {'id': 'P010', 'nome': 'Jogo de Aventura', 'categoria': 'games', 'preco': 249.90, 'quantidade': 9,
     'icone': '🗡️', 'descricao': 'Mídia física, legendado em português.'},
    {'id': 'P011', 'nome': 'Cafeteira Espresso', 'categoria': 'casa', 'preco': 899.00, 'quantidade': 4,
     'icone': '☕', 'descricao': '15 bar, vaporizador de leite.'},
    {'id': 'P012', 'nome': 'Luminária LED', 'categoria': 'casa', 'preco': 129.90, 'quantidade': 18,
     'icone': '💡', 'descricao': 'Três temperaturas de cor, USB-C.'},
]
