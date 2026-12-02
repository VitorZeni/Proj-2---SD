@echo off
REM Abre cada componente em uma janela separada
cd /d "%~dp0"

python -c "import pika, flask, requests, cryptography" 2>nul || python -m pip install -r requirements.txt
if not exist keys\gateway\private.pem python keys\gerar_chaves.py

docker compose up -d
echo Aguardando o RabbitMQ subir...
timeout /t 8 /nobreak >nul

start "MS Estoque"     cmd /k python ms_estoque\ms_estoque.py
start "MS Pagamento"   cmd /k python ms_pagamento\ms_pagamento.py
start "MS Entrega"     cmd /k python ms_entrega\ms_entrega.py
start "MS Promocoes"   cmd /k python ms_promocoes\ms_promocoes.py
start "Mock Pagamento" cmd /k python mock_pagamento\mock_pagamento.py
start "API Gateway"    cmd /k python ms_gateway\ms_gateway.py
start "Frontend"       cmd /k node frontend\server.js

timeout /t 3 /nobreak >nul
start http://127.0.0.1:3000
