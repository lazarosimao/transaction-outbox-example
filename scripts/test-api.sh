#!/bin/bash

# Script de teste da API Transactional Outbox
# Este script demonstra o fluxo completo do padrão

API_URL="${API_URL:-http://localhost:3000}"

echo "=============================================="
echo "Testando API Transactional Outbox"
echo "=============================================="
echo ""

# Função para fazer requisições com formatação
request() {
    local method=$1
    local endpoint=$2
    local data=$3
    
    echo ">>> $method $endpoint"
    if [ -n "$data" ]; then
        echo "Payload: $data"
    fi
    echo ""
    
    if [ "$method" = "GET" ]; then
        curl -s -X GET "$API_URL$endpoint" | jq .
    elif [ "$method" = "POST" ]; then
        curl -s -X POST "$API_URL$endpoint" -H "Content-Type: application/json" -d "$data" | jq .
    elif [ "$method" = "PUT" ]; then
        curl -s -X PUT "$API_URL$endpoint" -H "Content-Type: application/json" -d "$data" | jq .
    elif [ "$method" = "DELETE" ]; then
        curl -s -X DELETE "$API_URL$endpoint" | jq .
    fi
    
    echo ""
    echo "----------------------------------------------"
    echo ""
}

# 1. Health Check
echo "1. Verificando saúde da API..."
request GET "/health"

# 2. Listar usuários existentes
echo "2. Listando usuários existentes..."
request GET "/users"

# 3. Criar novo usuário
echo "3. Criando novo usuário (isso gera 3 eventos no outbox)..."
request POST "/users" '{"name": "Carlos Teste", "email": "carlos@teste.com", "otherData": {"department": "Engineering", "role": "Senior Developer"}}'

# 4. Verificar outbox após criação
echo "4. Verificando eventos no outbox..."
sleep 2
request GET "/outbox?status=PENDING"

# 5. Criar outro usuário
echo "5. Criando outro usuário..."
request POST "/users" '{"name": "Ana Paula", "email": "ana@teste.com", "otherData": {"department": "Product", "role": "Product Manager"}}'

# 6. Atualizar usuário
echo "6. Atualizando usuário (ID 3)..."
request PUT "/users/3" '{"name": "Carlos Teste Atualizado", "otherData": {"department": "Engineering", "role": "Tech Lead"}}'

# 7. Verificar estatísticas do outbox
echo "7. Verificando estatísticas do outbox..."
request GET "/outbox/stats"

# 8. Aguardar processamento do relay
echo "8. Aguardando processamento do relay (5 segundos)..."
sleep 5

# 9. Verificar eventos processados
echo "9. Verificando eventos após processamento..."
request GET "/outbox?status=SENT&limit=10"

# 10. Estatísticas finais
echo "10. Estatísticas finais..."
request GET "/outbox/stats"

echo "=============================================="
echo "Teste concluído!"
echo "=============================================="
echo ""
echo "Para verificar os eventos no Kafka, acesse: http://localhost:8080"
echo "Para verificar o SNS no LocalStack:"
echo "  aws --endpoint-url=http://localhost:4566 sqs receive-message --queue-url http://localhost:4566/000000000000/outbox-notifications-queue"
