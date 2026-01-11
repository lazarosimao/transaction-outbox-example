#!/bin/bash

echo "Aguardando Kafka estar pronto..."
sleep 10

# Criar tópicos Kafka
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic user-events --partitions 3 --replication-factor 1
kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic audit-events --partitions 3 --replication-factor 1

echo "Tópicos Kafka criados:"
kafka-topics --bootstrap-server kafka:29092 --list
