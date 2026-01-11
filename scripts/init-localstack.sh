#!/bin/bash

echo "Inicializando LocalStack - Criando recursos AWS..."

# Aguardar LocalStack estar pronto
sleep 5

# Criar tópico SNS
awslocal sns create-topic --name outbox-notifications

# Criar fila SQS para receber mensagens do SNS (para teste/debug)
awslocal sqs create-queue --queue-name outbox-notifications-queue

# Obter ARN do tópico SNS
SNS_ARN=$(awslocal sns list-topics --query 'Topics[0].TopicArn' --output text)

# Obter ARN da fila SQS
SQS_ARN=$(awslocal sqs get-queue-attributes --queue-url http://localhost:4566/000000000000/outbox-notifications-queue --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

# Subscrever a fila SQS ao tópico SNS
awslocal sns subscribe --topic-arn $SNS_ARN --protocol sqs --notification-endpoint $SQS_ARN

echo "LocalStack inicializado com sucesso!"
echo "SNS Topic ARN: $SNS_ARN"
echo "SQS Queue ARN: $SQS_ARN"

# Listar recursos criados
echo ""
echo "=== Recursos criados ==="
awslocal sns list-topics
awslocal sqs list-queues
