/*
 * TRABALHO 2 - MICROSSERVIÇOS, MENSAGERIA, REST E SSE
 * Disciplina: Sistemas Distribuídos — Profa. Ana Cristina Barreiras Kochem Vendramin
 * Aluno: Vitor Chiuco Zeni
 *
 * Servidor estático do frontend (Node.js, sem dependências).
 * Serve a pasta public/ e o /config.js com a URL do API Gateway.
 *
 *   node frontend/server.js            -> http://127.0.0.1:3000
 *   PORTA=3001 GATEWAY_URL=... node frontend/server.js
 */

const http = require('http');
const fs = require('fs');
const path = require('path');

const PORTA = Number(process.env.PORTA || 3000);
const HOST = process.env.HOST || '127.0.0.1';
const GATEWAY_URL = process.env.GATEWAY_URL || 'http://127.0.0.1:5000';
const PASTA_PUBLICA = path.join(__dirname, 'public');

const TIPOS = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

const servidor = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);

  if (url.pathname === '/config.js') {
    res.writeHead(200, { 'Content-Type': TIPOS['.js'], 'Cache-Control': 'no-store' });
    res.end(`window.CONFIG = ${JSON.stringify({ GATEWAY_URL })};\n`);
    return;
  }

  const relativo = url.pathname === '/' ? 'index.html' : decodeURIComponent(url.pathname).replace(/^\/+/, '');
  const arquivo = path.join(PASTA_PUBLICA, relativo);
  if (!arquivo.startsWith(PASTA_PUBLICA + path.sep)) {      // bloqueia "../"
    res.writeHead(403).end('Proibido');
    return;
  }

  fs.readFile(arquivo, (erro, conteudo) => {
    if (erro) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }).end('Não encontrado');
      return;
    }
    res.writeHead(200, { 'Content-Type': TIPOS[path.extname(arquivo)] || 'application/octet-stream' });
    res.end(conteudo);
  });
});

servidor.listen(PORTA, HOST, () => {
  console.log(`[Frontend] http://${HOST}:${PORTA}  (API Gateway: ${GATEWAY_URL})`);
});
