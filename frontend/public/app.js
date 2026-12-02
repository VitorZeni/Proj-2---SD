/*
 * TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
 * BSI
 * Disciplina: Sistemas Distribuídos
 * Professora: Ana Cristina Barreiras Kochem Vendramin
 *
 * Aluno: Vitor Chiuco Zeni
 *
 * Frontend web: catálogo, carrinho, pedidos (REST + SSE) e inscrição em promoções.
 */
'use strict';

const API = (window.CONFIG && window.CONFIG.GATEWAY_URL) || 'http://127.0.0.1:5000';

// --- Utilidades ---
const $ = (seletor, raiz = document) => raiz.querySelector(seletor);
const $$ = (seletor, raiz = document) => [...raiz.querySelectorAll(seletor)];
const moeda = new Intl.NumberFormat('pt-BR', { style: 'currency', currency: 'BRL' });
const dataHora = new Intl.DateTimeFormat('pt-BR', { dateStyle: 'short', timeStyle: 'medium' });
const hora = new Intl.DateTimeFormat('pt-BR', { timeStyle: 'medium' });

function esc(texto) {
  return String(texto ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
function formatarData(iso) { const d = new Date(iso); return isNaN(d) ? '' : dataHora.format(d); }
function curto(id) { return String(id || '').slice(0, 8); }
function novoId() {
  if (window.crypto && crypto.randomUUID) return crypto.randomUUID();
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

const armazenamento = {
  ler(chave, padrao) {
    try { const v = localStorage.getItem(chave); return v ? JSON.parse(v) : padrao; } catch { return padrao; }
  },
  gravar(chave, valor) {
    try { localStorage.setItem(chave, JSON.stringify(valor)); } catch { /* Modo privado */ }
  },
};

// --- Estado ---
const estado = {
  usuario: armazenamento.ler('loja.usuario', null),          // { id, nome }
  produtos: [],
  categorias: [],
  filtro: 'todas',
  busca: '',
  carrinho: armazenamento.ler('loja.carrinho', {}),           // produto_id -> { quantidade, produto }
  pedidos: new Map(),                                         // pedido_id -> pedido
  abasPagamento: new Map(),                                   // pedido_id -> Window aberta no clique
  inscricoes: armazenamento.ler('loja.inscricoes', {}),       // email -> [categorias]
  sse: null,
  recentes: new Set(),
};

const CATEGORIAS_PADRAO = [
  { id: 'eletronicos', nome: 'Eletrônicos', icone: '💻' },
  { id: 'livros', nome: 'Livros', icone: '📚' },
  { id: 'games', nome: 'Games', icone: '🎮' },
  { id: 'casa', nome: 'Casa', icone: '🏠' },
];

const STATUS = {
  AGUARDANDO_ESTOQUE:   { rotulo: 'Aguardando estoque',   classe: '',        etapa: 1, icone: '📦' },
  ESTOQUE_CONFIRMADO:   { rotulo: 'Estoque confirmado',   classe: '',        etapa: 2, icone: '✅' },
  AGUARDANDO_PAGAMENTO: { rotulo: 'Aguardando pagamento', classe: 'aviso',   etapa: 2, icone: '💳' },
  PAGAMENTO_APROVADO:   { rotulo: 'Pagamento aprovado',   classe: 'sucesso', etapa: 3, icone: '💰' },
  ENVIADO:              { rotulo: 'Enviado',              classe: 'sucesso', etapa: 4, icone: '🚚' },
  ESTOQUE_INDISPONIVEL: { rotulo: 'Estoque indisponível', classe: 'perigo',  etapa: 1, icone: '⛔', falha: true },
  PAGAMENTO_RECUSADO:   { rotulo: 'Pagamento recusado',   classe: 'perigo',  etapa: 2, icone: '❌', falha: true },
  CANCELADO:            { rotulo: 'Cancelado',            classe: 'perigo',  etapa: null, icone: '🚫', falha: true },
};
const ETAPAS = ['Pedido criado', 'Estoque confirmado', 'Pagamento aprovado', 'Enviado'];
const CANCELAVEIS = new Set(['AGUARDANDO_ESTOQUE', 'ESTOQUE_CONFIRMADO', 'AGUARDANDO_PAGAMENTO']);

// --- API REST ---
async function api(caminho, opcoes = {}) {
  const config = { ...opcoes };
  if (config.body) config.headers = { 'Content-Type': 'application/json', ...(config.headers || {}) };
  let resposta;
  try {
    resposta = await fetch(API + caminho, config);
  } catch {
    throw new Error('Não foi possível falar com o API Gateway. Ele está rodando?');
  }
  let dados = null;
  try { dados = await resposta.json(); } catch { /* Corpo vazio */ }
  if (!resposta.ok) throw new Error((dados && dados.erro) || `Erro HTTP ${resposta.status}`);
  return dados;
}

// --- Toasts ---
function toast(mensagem, tipo = 'info', acao = null, duracao = 5000) {
  const icones = { info: 'ℹ️', sucesso: '✅', erro: '⚠️', aviso: '🔔' };
  const el = document.createElement('div');
  el.className = `toast ${tipo}`;
  el.innerHTML = `<span>${icones[tipo] || ''}</span><div>${esc(mensagem)}</div><button class="x" aria-label="Fechar">✕</button>`;
  if (acao) {
    const botao = document.createElement('button');
    botao.className = 'botao primario pequeno acao';
    botao.textContent = acao.rotulo;
    botao.addEventListener('click', () => { acao.executar(); remover(); });
    el.appendChild(botao);
  }
  const remover = () => { el.classList.add('saindo'); setTimeout(() => el.remove(), 250); };
  $('.x', el).addEventListener('click', remover);
  $('#toasts').appendChild(el);
  setTimeout(remover, acao ? Math.max(duracao, 12000) : duracao);
}

// --- Navegação ---
function mudarAba(nome) {
  $$('.aba').forEach(b => b.classList.toggle('ativa', b.dataset.aba === nome));
  $$('.secao').forEach(s => { s.hidden = s.id !== `aba-${nome}`; });
  if (location.hash !== `#${nome}`) history.replaceState(null, '', `#${nome}`);
}

// --- Usuário ---
function renderUsuario() {
  const nome = estado.usuario ? estado.usuario.nome : 'Entrar';
  $('#nome-usuario').textContent = nome;
  $('#avatar-usuario').textContent = estado.usuario ? nome.trim().charAt(0).toUpperCase() : '?';
  $('#botao-usuario').title = estado.usuario ? `Cliente ${estado.usuario.id}\nClique para trocar` : 'Identificar-se';
}

function abrirDialogoUsuario() {
  const dialogo = $('#dialogo-usuario');
  $('#campo-nome').value = estado.usuario ? estado.usuario.nome : '';
  $('#campo-novo-cliente').checked = !estado.usuario;
  $('#campo-novo-cliente').disabled = !estado.usuario;
  dialogo.showModal();
}

function definirUsuario(nome, novo) {
  const trocouId = novo || !estado.usuario;
  estado.usuario = { id: trocouId ? novoId() : estado.usuario.id, nome };
  armazenamento.gravar('loja.usuario', estado.usuario);
  renderUsuario();
  if (trocouId) {
    estado.pedidos.clear();
    renderPedidos();
    conectarSSE();
    carregarPedidos();
  }
}

// --- SSE ---
function definirStatusSSE(situacao) {
  const rotulos = { conectado: 'Tempo real', conectando: 'Conectando...', reconectando: 'Reconectando...', desconectado: 'Offline' };
  const el = $('#status-sse');
  el.dataset.estado = situacao;
  $('.rotulo', el).textContent = rotulos[situacao];
}

function conectarSSE() {
  if (!estado.usuario) return;
  if (estado.sse) estado.sse.close();
  definirStatusSSE('conectando');

  const fonte = new EventSource(`${API}/api/eventos/${encodeURIComponent(estado.usuario.id)}`);
  estado.sse = fonte;

  fonte.addEventListener('conectado', () => {
    definirStatusSSE('conectado');
    carregarPedidos();      // Sincroniza o que mudou enquanto estava desconectado
  });
  fonte.addEventListener('pedido', evento => {
    try { receberNotificacao(JSON.parse(evento.data)); } catch (e) { console.error('SSE inválido', e); }
  });
  fonte.onerror = () => {
    if (fonte.readyState === EventSource.CLOSED) {
      definirStatusSSE('desconectado');
      setTimeout(() => { if (estado.sse === fonte) conectarSSE(); }, 5000);
    } else {
      definirStatusSSE('reconectando');
    }
  };
}

function receberNotificacao({ origem, mensagem, pedido }) {
  const atualizado = guardarPedido(pedido);
  adicionarAoFeed(pedido, mensagem, origem);
  if (!atualizado) return;

  estado.recentes.add(pedido.id);
  renderPedidos();
  tratarAbaPagamento(pedido);

  const info = STATUS[pedido.status] || {};
  const tipo = info.falha ? 'erro' : info.classe === 'sucesso' ? 'sucesso' : 'aviso';
  if (pedido.status === 'AGUARDANDO_PAGAMENTO' && !estado.abasPagamento.has(pedido.id)) {
    toast(`Pedido #${curto(pedido.id)}: ${mensagem}`, 'aviso', {
      rotulo: 'Abrir pagamento', executar: () => window.open(pedido.checkout_url, '_blank'),
    });
  } else if (pedido.status !== 'AGUARDANDO_ESTOQUE') {
    toast(`Pedido #${curto(pedido.id)}: ${mensagem}`, tipo);
  }

  // Reserva/devolução mudam o estoque: atualiza o catálogo
  if (['ESTOQUE_CONFIRMADO', 'ESTOQUE_INDISPONIVEL', 'PAGAMENTO_RECUSADO', 'CANCELADO'].includes(pedido.status)) {
    carregarProdutos(false);
  }
}

// O SSE pode chegar antes da resposta REST: guarda só se for mais novo que o conhecido
function guardarPedido(pedido) {
  const atual = estado.pedidos.get(pedido.id);
  const tamanho = p => (p.historico || []).length;
  if (atual && (tamanho(atual) > tamanho(pedido) || (tamanho(atual) === tamanho(pedido) && atual.status === pedido.status))) {
    return false;
  }
  estado.pedidos.set(pedido.id, pedido);
  return true;
}

function adicionarAoFeed(pedido, mensagem, origem) {
  const feed = $('#feed');
  $('.vazio-feed', feed)?.remove();
  const info = STATUS[pedido.status] || {};
  const item = document.createElement('li');
  item.className = info.falha ? 'perigo' : info.classe || '';
  item.innerHTML = `${info.icone || '🔔'} <strong>#${esc(curto(pedido.id))}</strong> ${esc(mensagem)}
    <small>${esc(hora.format(new Date()))} · evento <code>${esc(origem)}</code></small>`;
  feed.prepend(item);
  while (feed.children.length > 50) feed.lastElementChild.remove();
}

// --- Aba de pagamento ---
function escreverNaAba(aba, titulo, texto, cor = '#3557d6') {
  try {
    aba.document.open();
    aba.document.write(`<!doctype html><html lang="pt-BR"><head><meta charset="utf-8"><title>${esc(titulo)}</title>
      <style>body{margin:0;min-height:100vh;display:grid;place-items:center;font-family:system-ui,sans-serif;background:#f4f6fb;color:#1b2333}
      .c{background:#fff;padding:32px 40px;border-radius:16px;box-shadow:0 10px 30px rgba(0,0,0,.1);text-align:center;max-width:420px}
      .s{width:36px;height:36px;margin:0 auto 16px;border:4px solid ${cor};border-right-color:transparent;border-radius:50%;animation:g .8s linear infinite}
      @keyframes g{to{transform:rotate(360deg)}}</style></head>
      <body><div class="c">${cor === '#d64545' ? '<div style="font-size:40px">⛔</div>' : '<div class="s"></div>'}
      <h2>${esc(titulo)}</h2><p>${esc(texto)}</p></div></body></html>`);
    aba.document.close();
  } catch { /* A aba já está em outro domínio */ }
}

// Leva a aba aberta no clique de "Finalizar" para a URL do Mock
function tratarAbaPagamento(pedido) {
  const aba = estado.abasPagamento.get(pedido.id);
  if (!aba) return;
  if (aba.closed) { estado.abasPagamento.delete(pedido.id); return; }

  if (pedido.status === 'AGUARDANDO_PAGAMENTO' && pedido.checkout_url) {
    aba.location.href = pedido.checkout_url;
    estado.abasPagamento.delete(pedido.id);
    toast(`Pagamento do pedido #${curto(pedido.id)} aberto em nova aba.`, 'info');
  } else if (pedido.status === 'ESTOQUE_CONFIRMADO') {
    escreverNaAba(aba, 'Estoque confirmado', 'Gerando a cobrança no provedor de pagamento...');
  } else if ((STATUS[pedido.status] || {}).falha) {
    escreverNaAba(aba, STATUS[pedido.status].rotulo, pedido.motivo || 'Você já pode fechar esta aba.', '#d64545');
    estado.abasPagamento.delete(pedido.id);
  } else if (pedido.status === 'PAGAMENTO_APROVADO' || pedido.status === 'ENVIADO') {
    aba.close();            // Já foi pago por outro caminho
    estado.abasPagamento.delete(pedido.id);
  }
}

// --- Catálogo ---
async function carregarCategorias() {
  try {
    estado.categorias = await api('/api/categorias');
  } catch {
    estado.categorias = CATEGORIAS_PADRAO;
  }
  renderFiltros();
  renderOpcoesCategorias();
}

async function carregarProdutos(mostrarEsqueleto = true) {
  const grade = $('#grade-produtos');
  if (mostrarEsqueleto && !estado.produtos.length) {
    grade.innerHTML = '<div class="esqueleto"></div>'.repeat(4);
  }
  try {
    estado.produtos = await api('/api/produtos');
    renderProdutos();
    renderCarrinho();
  } catch (e) {
    grade.innerHTML = `<div class="vazio"><span class="icone-grande">🔌</span>${esc(e.message)}
      <br><button class="botao secundario pequeno" onclick="carregarProdutos()" style="margin-top:.8rem">Tentar de novo</button></div>`;
  }
}

function categoria(id) {
  return estado.categorias.find(c => c.id === id) || { id, nome: id, icone: '🏷️' };
}

function renderFiltros() {
  const filtros = [{ id: 'todas', nome: 'Todas', icone: '✨' }, ...estado.categorias];
  $('#filtros-categoria').innerHTML = filtros.map(c =>
    `<button class="filtro ${estado.filtro === c.id ? 'ativo' : ''}" data-categoria="${esc(c.id)}">${c.icone} ${esc(c.nome)}</button>`).join('');
}

function renderProdutos() {
  const termo = estado.busca.trim().toLowerCase();
  const visiveis = estado.produtos.filter(p =>
    (estado.filtro === 'todas' || p.categoria === estado.filtro) &&
    (!termo || `${p.nome} ${p.descricao}`.toLowerCase().includes(termo)));

  const grade = $('#grade-produtos');
  if (!visiveis.length) {
    grade.innerHTML = `<div class="vazio"><span class="icone-grande">🔍</span>Nenhum produto disponível ${termo ? 'para essa busca' : 'nesta categoria'}.</div>`;
    return;
  }
  grade.innerHTML = visiveis.map(p => {
    const noCarrinho = (estado.carrinho[p.id] || {}).quantidade || 0;
    const restante = Math.max(p.quantidade - noCarrinho, 0);
    const cat = categoria(p.categoria);
    return `<article class="produto" data-id="${esc(p.id)}">
      <div class="produto-icone">${esc(p.icone || cat.icone)}</div>
      <span class="produto-categoria">${cat.icone} ${esc(cat.nome)}</span>
      <h3>${esc(p.nome)}</h3>
      <p>${esc(p.descricao)}</p>
      <div class="produto-preco">${moeda.format(p.preco)}</div>
      <div class="produto-estoque ${p.quantidade <= 3 ? 'baixo' : ''}">
        ${p.quantidade <= 3 ? `Só ${p.quantidade} em estoque!` : `${p.quantidade} em estoque`}
        ${noCarrinho ? ` · ${noCarrinho} no carrinho` : ''}</div>
      <div class="produto-acoes">
        <div class="quantidade" data-max="${restante}">
          <button data-acao="menos" aria-label="Diminuir" ${restante ? '' : 'disabled'}>−</button>
          <span>${restante ? 1 : 0}</span>
          <button data-acao="mais" aria-label="Aumentar" ${restante > 1 ? '' : 'disabled'}>+</button>
        </div>
        <button class="botao primario" data-acao="adicionar" ${restante ? '' : 'disabled'}>
          ${restante ? 'Adicionar' : 'No limite'}</button>
      </div>
    </article>`;
  }).join('');
}

function cliqueNaGrade(evento) {
  const botao = evento.target.closest('button[data-acao]');
  if (!botao) return;
  const card = botao.closest('.produto');
  const seletor = $('.quantidade', card);
  const max = Number(seletor.dataset.max);
  const visor = $('span', seletor);
  let quantidade = Number(visor.textContent);

  if (botao.dataset.acao === 'mais' || botao.dataset.acao === 'menos') {
    quantidade = Math.min(Math.max(quantidade + (botao.dataset.acao === 'mais' ? 1 : -1), 1), max);
    visor.textContent = quantidade;
    $('[data-acao="menos"]', seletor).disabled = quantidade <= 1;
    $('[data-acao="mais"]', seletor).disabled = quantidade >= max;
    return;
  }
  const produto = estado.produtos.find(p => p.id === card.dataset.id);
  adicionarAoCarrinho(produto, quantidade);
}

// --- Carrinho ---
function salvarCarrinho() { armazenamento.gravar('loja.carrinho', estado.carrinho); }

function adicionarAoCarrinho(produto, quantidade) {
  const item = estado.carrinho[produto.id] || { quantidade: 0 };
  item.quantidade += quantidade;
  item.produto = { id: produto.id, nome: produto.nome, preco: produto.preco, icone: produto.icone };
  estado.carrinho[produto.id] = item;
  salvarCarrinho();
  renderCarrinho();
  renderProdutos();
  toast(`${quantidade}x ${produto.nome} adicionado ao carrinho.`, 'sucesso', null, 2500);
}

function alterarItem(produtoId, delta) {
  const item = estado.carrinho[produtoId];
  if (!item) return;
  item.quantidade += delta;
  if (item.quantidade <= 0) delete estado.carrinho[produtoId];
  salvarCarrinho();
  renderCarrinho();
  renderProdutos();
}

function renderCarrinho() {
  const itens = Object.values(estado.carrinho);
  const totalItens = itens.reduce((s, i) => s + i.quantidade, 0);
  const contador = $('#contador-carrinho');
  contador.hidden = !totalItens;
  contador.textContent = totalItens;

  const lista = $('#itens-carrinho');
  if (!itens.length) {
    lista.innerHTML = '<div class="vazio" style="margin-top:1rem"><span class="icone-grande">🛒</span>Seu carrinho está vazio.</div>';
  } else {
    lista.innerHTML = itens.map(({ produto, quantidade }) => {
      const atual = estado.produtos.find(p => p.id === produto.id);
      let alerta = '';
      if (estado.produtos.length && !atual) alerta = 'Esgotado no momento';
      else if (atual && quantidade > atual.quantidade) alerta = `Só ${atual.quantidade} disponível(is)`;
      return `<div class="item-carrinho" data-id="${esc(produto.id)}">
        <span class="icone">${esc(produto.icone || '📦')}</span>
        <div><div class="nome">${esc(produto.nome)}</div>
          <div class="preco">${moeda.format(produto.preco)} cada</div>
          ${alerta ? `<div class="alerta">⚠ ${esc(alerta)}</div>` : ''}</div>
        <div class="direita">
          <div class="quantidade">
            <button data-delta="-1" aria-label="Diminuir">−</button><span>${quantidade}</span>
            <button data-delta="1" aria-label="Aumentar" ${atual && quantidade >= atual.quantidade ? 'disabled' : ''}>+</button>
          </div>
          <strong>${moeda.format(produto.preco * quantidade)}</strong>
        </div>
      </div>`;
    }).join('');
  }
  const total = itens.reduce((s, i) => s + i.produto.preco * i.quantidade, 0);
  $('#total-carrinho').textContent = moeda.format(total);
  $('#botao-finalizar').disabled = !itens.length;
}

function abrirCarrinho() {
  $('#carrinho').classList.add('aberta');
  $('#carrinho').setAttribute('aria-hidden', 'false');
  $('#sobreposicao').hidden = false;
}
function fecharCarrinho() {
  $('#carrinho').classList.remove('aberta');
  $('#carrinho').setAttribute('aria-hidden', 'true');
  $('#sobreposicao').hidden = true;
}

async function finalizarPedido() {
  if (!estado.usuario) { abrirDialogoUsuario(); return; }
  const itens = Object.entries(estado.carrinho).map(([produto_id, i]) => ({ produto_id, quantidade: i.quantidade }));
  if (!itens.length) return;

  // Abre a aba já no clique, senão o navegador bloqueia. Ela espera a URL chegar pelo SSE
  const aba = window.open('', '_blank');
  if (aba) escreverNaAba(aba, 'Preparando seu pagamento', 'Criando o pedido e verificando o estoque...');

  const botao = $('#botao-finalizar');
  botao.classList.add('carregando');
  botao.disabled = true;
  try {
    const pedido = await api('/api/pedidos', {
      method: 'POST',
      body: JSON.stringify({ cliente_id: estado.usuario.id, cliente_nome: estado.usuario.nome, itens }),
    });
    if (aba) estado.abasPagamento.set(pedido.id, aba);
    guardarPedido(pedido);
    estado.recentes.add(pedido.id);
    estado.carrinho = {};
    salvarCarrinho();
    renderCarrinho();
    fecharCarrinho();
    mudarAba('pedidos');
    renderPedidos();
    toast(`Pedido #${curto(pedido.id)} criado! Acompanhe o status em tempo real.`, 'sucesso');
    tratarAbaPagamento(estado.pedidos.get(pedido.id));   // O SSE pode ter chegado antes
    if (!aba) toast('Seu navegador bloqueou a nova aba. Use o botão "Pagar agora" no pedido.', 'aviso');
  } catch (e) {
    if (aba) aba.close();
    toast(e.message, 'erro');
  } finally {
    botao.classList.remove('carregando');
    botao.disabled = !Object.keys(estado.carrinho).length;
  }
}

// --- Pedidos ---
async function carregarPedidos() {
  if (!estado.usuario) return;
  try {
    const pedidos = await api(`/api/pedidos?cliente_id=${encodeURIComponent(estado.usuario.id)}`);
    pedidos.forEach(guardarPedido);
    renderPedidos();
    pedidos.forEach(p => tratarAbaPagamento(estado.pedidos.get(p.id)));
  } catch (e) {
    if (!estado.pedidos.size) {
      $('#lista-pedidos').innerHTML = `<div class="vazio"><span class="icone-grande">🔌</span>${esc(e.message)}</div>`;
    }
  }
}

function renderEtapas(pedido) {
  const info = STATUS[pedido.status] || { etapa: 1 };
  let etapaFalha = info.falha ? info.etapa : null;
  if (pedido.status === 'CANCELADO') {
    // Marca como falha a etapa em que o pedido estava
    const anterior = [...(pedido.historico || [])].reverse().find(h => h.status !== 'CANCELADO');
    etapaFalha = anterior ? (STATUS[anterior.status] || {}).etapa || 1 : 1;
  }
  return `<ol class="etapas">${ETAPAS.map((nome, i) => {
    let classe = '', marcador = i + 1;
    if (etapaFalha !== null) {
      if (i < etapaFalha) { classe = 'feita'; marcador = '✓'; }
      else if (i === etapaFalha) { classe = 'falhou'; marcador = '✕'; }
    } else if (i < info.etapa || pedido.status === 'ENVIADO') { classe = 'feita'; marcador = '✓'; }
    else if (i === info.etapa) { classe = 'atual'; }
    const rotulo = classe === 'falhou' ? STATUS[pedido.status].rotulo
      : (i === 2 && pedido.status === 'AGUARDANDO_PAGAMENTO') ? 'Aguardando pagamento' : nome;
    return `<li class="etapa ${classe}"><span class="marcador">${marcador}</span>${esc(rotulo)}</li>`;
  }).join('')}</ol>`;
}

function renderDetalhes(pedido) {
  if (pedido.status === 'ENVIADO' && pedido.nota_fiscal) {
    const nf = pedido.nota_fiscal;
    return `<div class="pedido-info sucesso"><dl>
      <dt>Nota fiscal</dt><dd>Nº ${esc(nf.numero)} · série ${esc(nf.serie)}</dd>
      <dt>Chave</dt><dd><code>${esc(nf.chave_acesso)}</code></dd>
      <dt>Transportadora</dt><dd>${esc(pedido.transportadora)}</dd>
      <dt>Rastreio</dt><dd><strong>${esc(pedido.codigo_rastreio)}</strong></dd>
      <dt>Previsão</dt><dd>${esc(new Date(pedido.previsao_entrega + 'T12:00:00').toLocaleDateString('pt-BR'))}</dd>
    </dl></div>`;
  }
  if (pedido.status === 'ESTOQUE_INDISPONIVEL') {
    const itens = (pedido.itens_indisponiveis || []).map(i =>
      `${esc(i.nome)}: pediu ${esc(i.solicitado)}, há ${esc(i.disponivel)}`).join('<br>');
    return `<div class="pedido-info perigo">${esc(pedido.motivo || 'Estoque insuficiente')}${itens ? `<br>${itens}` : ''}</div>`;
  }
  if (pedido.status === 'PAGAMENTO_RECUSADO') {
    return `<div class="pedido-info perigo">${esc(pedido.motivo || 'Pagamento recusado')}. O estoque reservado foi devolvido.</div>`;
  }
  if (pedido.status === 'CANCELADO') {
    return '<div class="pedido-info perigo">Pedido cancelado por você. O estoque reservado foi devolvido.</div>';
  }
  return '';
}

function renderPedidos() {
  const pedidos = [...estado.pedidos.values()].sort((a, b) => (b.criado_em || '').localeCompare(a.criado_em || ''));
  const ativos = pedidos.filter(p => !(STATUS[p.status] || {}).falha && p.status !== 'ENVIADO').length;
  const contador = $('#contador-pedidos');
  contador.hidden = !ativos;
  contador.textContent = ativos;

  const lista = $('#lista-pedidos');
  if (!pedidos.length) {
    lista.innerHTML = `<div class="vazio"><span class="icone-grande">🧾</span>Você ainda não fez pedidos.
      <br><button class="botao primario pequeno" data-ir="catalogo" style="margin-top:.8rem">Ver catálogo</button></div>`;
    return;
  }

  lista.innerHTML = pedidos.map(p => {
    const info = STATUS[p.status] || { rotulo: p.status, classe: '' };
    const acoes = [];
    if (p.status === 'AGUARDANDO_PAGAMENTO' && p.checkout_url) {
      acoes.push(`<a class="botao sucesso pequeno" href="${esc(p.checkout_url)}" target="_blank" rel="noopener">💳 Pagar agora</a>`);
    }
    if (CANCELAVEIS.has(p.status)) {
      acoes.push(`<button class="botao perigo-suave pequeno" data-cancelar="${esc(p.id)}">Cancelar pedido</button>`);
    }
    const historico = (p.historico || []).map(h =>
      `<li><time>${esc(formatarData(h.em))}</time>${esc(h.mensagem)}</li>`).join('');

    return `<article class="pedido ${estado.recentes.has(p.id) ? 'recente' : ''}" data-id="${esc(p.id)}">
      <div class="pedido-topo">
        <div><div class="pedido-id">Pedido #${esc(curto(p.id))}</div>
          <div class="pedido-data">${esc(formatarData(p.criado_em))}</div></div>
        <span class="selo ${info.classe}">${info.icone || ''} ${esc(info.rotulo)}</span>
      </div>
      ${renderEtapas(p)}
      <ul class="pedido-itens">${(p.itens || []).map(i =>
        `<li><span>${esc(i.icone || '📦')} ${esc(i.quantidade)}x ${esc(i.nome)}</span>
             <span>${moeda.format(i.quantidade * i.preco_unitario)}</span></li>`).join('')}</ul>
      <div class="pedido-total"><span>Total</span><span>${moeda.format(p.valor_total)}</span></div>
      ${renderDetalhes(p)}
      ${acoes.length ? `<div class="pedido-acoes">${acoes.join('')}</div>` : ''}
      <details class="historico"><summary>Histórico (${(p.historico || []).length} eventos)</summary><ol>${historico}</ol></details>
    </article>`;
  }).join('');
  estado.recentes.clear();
}

async function cancelarPedido(pedidoId, botao) {
  if (!confirm(`Cancelar o pedido #${curto(pedidoId)}? O estoque reservado será devolvido.`)) return;
  botao.classList.add('carregando');
  try {
    const pedido = await api(`/api/pedidos/${encodeURIComponent(pedidoId)}?cliente_id=${encodeURIComponent(estado.usuario.id)}`,
      { method: 'DELETE' });
    guardarPedido(pedido);
    renderPedidos();
    tratarAbaPagamento(pedido);
  } catch (e) {
    toast(e.message, 'erro');
    botao.classList.remove('carregando');
  }
}

// --- Promoções ---
function renderOpcoesCategorias() {
  $('#opcoes-categorias').innerHTML = estado.categorias.map(c =>
    `<label class="opcao-categoria"><input type="checkbox" value="${esc(c.id)}">
      <span><span class="icone">${c.icone}</span>${esc(c.nome)}</span></label>`).join('');
}

function renderInscricoes() {
  const lista = $('#lista-inscricoes');
  const emails = Object.keys(estado.inscricoes);
  if (!emails.length) {
    lista.innerHTML = '<li class="cats">Nenhuma inscrição ainda.</li>';
    return;
  }
  lista.innerHTML = emails.map(email => `<li>
      <div><div class="email">${esc(email)}</div>
        <div class="cats">${estado.inscricoes[email].map(id => `${categoria(id).icone} ${esc(categoria(id).nome)}`).join(' · ')}</div></div>
      <button class="botao perigo-suave pequeno" data-sair="${esc(email)}">Sair</button>
    </li>`).join('');
}

function lerFormularioInteresse() {
  const email = $('#campo-email').value.trim().toLowerCase();
  const categorias = $$('#opcoes-categorias input:checked').map(i => i.value);
  return { email, categorias };
}

function emailValido(email) { return /^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email); }

async function registrarInteresse(evento) {
  evento.preventDefault();
  const { email, categorias } = lerFormularioInteresse();
  if (!emailValido(email)) { toast('Informe um e-mail válido.', 'erro'); $('#campo-email').focus(); return; }
  if (!categorias.length) { toast('Selecione ao menos uma categoria.', 'erro'); return; }

  const botao = $('#botao-inscrever');
  botao.classList.add('carregando');
  try {
    const resposta = await api('/api/interesses', { method: 'POST', body: JSON.stringify({ email, categorias }) });
    estado.inscricoes[email] = [...new Set([...(estado.inscricoes[email] || []), ...categorias])];
    armazenamento.gravar('loja.inscricoes', estado.inscricoes);
    renderInscricoes();
    toast(resposta.mensagem, 'sucesso');
  } catch (e) {
    toast(e.message, 'erro');
  } finally {
    botao.classList.remove('carregando');
  }
}

async function cancelarInteresse(email, categorias) {
  if (!emailValido(email)) { toast('Informe um e-mail válido.', 'erro'); $('#campo-email').focus(); return; }
  const consulta = categorias.length ? `?categorias=${encodeURIComponent(categorias.join(','))}` : '';
  try {
    const resposta = await api(`/api/interesses/${encodeURIComponent(email)}${consulta}`, { method: 'DELETE' });
    const restantes = categorias.length ? (estado.inscricoes[email] || []).filter(c => !categorias.includes(c)) : [];
    if (restantes.length) estado.inscricoes[email] = restantes; else delete estado.inscricoes[email];
    armazenamento.gravar('loja.inscricoes', estado.inscricoes);
    renderInscricoes();
    toast(resposta.mensagem, 'sucesso');
  } catch (e) {
    toast(e.message, 'erro');
  }
}

// --- Eventos da interface ---
function ligarEventos() {
  document.addEventListener('click', e => {
    const aba = e.target.closest('[data-aba]');
    if (aba) { e.preventDefault(); mudarAba(aba.dataset.aba); }
    const ir = e.target.closest('[data-ir]');
    if (ir) mudarAba(ir.dataset.ir);
  });

  $('#filtros-categoria').addEventListener('click', e => {
    const botao = e.target.closest('[data-categoria]');
    if (!botao) return;
    estado.filtro = botao.dataset.categoria;
    renderFiltros();
    renderProdutos();
  });
  $('#campo-busca').addEventListener('input', e => { estado.busca = e.target.value; renderProdutos(); });
  $('#botao-recarregar').addEventListener('click', () => carregarProdutos());
  $('#grade-produtos').addEventListener('click', cliqueNaGrade);

  $('#botao-carrinho').addEventListener('click', abrirCarrinho);
  $('#fechar-carrinho').addEventListener('click', fecharCarrinho);
  $('#sobreposicao').addEventListener('click', fecharCarrinho);
  document.addEventListener('keydown', e => { if (e.key === 'Escape') fecharCarrinho(); });
  $('#itens-carrinho').addEventListener('click', e => {
    const botao = e.target.closest('[data-delta]');
    if (botao) alterarItem(botao.closest('.item-carrinho').dataset.id, Number(botao.dataset.delta));
  });
  $('#botao-finalizar').addEventListener('click', finalizarPedido);

  $('#lista-pedidos').addEventListener('click', e => {
    const botao = e.target.closest('[data-cancelar]');
    if (botao) cancelarPedido(botao.dataset.cancelar, botao);
  });
  $('#botao-limpar-feed').addEventListener('click', () => {
    $('#feed').innerHTML = '<li class="vazio-feed">Sem notificações.</li>';
  });

  $('#form-interesse').addEventListener('submit', registrarInteresse);
  $('#botao-cancelar-interesse').addEventListener('click', () => {
    const { email, categorias } = lerFormularioInteresse();
    cancelarInteresse(email, categorias);
  });
  $('#lista-inscricoes').addEventListener('click', e => {
    const botao = e.target.closest('[data-sair]');
    if (botao) cancelarInteresse(botao.dataset.sair, []);
  });

  $('#botao-usuario').addEventListener('click', abrirDialogoUsuario);
  $('#form-usuario').addEventListener('submit', e => {
    const nome = $('#campo-nome').value.trim();
    if (!nome) { e.preventDefault(); return; }
    definirUsuario(nome, $('#campo-novo-cliente').checked);
  });
  $('#dialogo-usuario').addEventListener('cancel', e => { if (!estado.usuario) e.preventDefault(); });

  window.addEventListener('focus', () => carregarProdutos(false));
}

// --- Início ---
async function iniciar() {
  ligarEventos();
  renderUsuario();
  renderCarrinho();
  renderPedidos();
  renderInscricoes();
  $('#feed').innerHTML = '<li class="vazio-feed">As notificações SSE aparecem aqui.</li>';
  const aba = location.hash.slice(1);
  mudarAba(['catalogo', 'pedidos', 'promocoes'].includes(aba) ? aba : 'catalogo');

  await carregarCategorias();
  carregarProdutos();
  if (estado.usuario) {
    conectarSSE();
    carregarPedidos();
  } else {
    abrirDialogoUsuario();
  }
}

iniciar();
