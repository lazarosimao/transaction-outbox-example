# Transactional Outbox Pattern - Demo

Este projeto demonstra a implementação do padrão **Transactional Outbox** para evitar o problema de **dual-write** em arquiteturas de microsserviços.

## Arquitetura

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              TRANSACTIONAL OUTBOX                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│   ┌──────────┐      ┌─────────────────────────────────────┐                 │
│   │  Client  │─────▶│            API (Node.js)            │                 │
│   └──────────┘      │  POST /users, PUT /users, etc.      │                 │
│                     └──────────────┬──────────────────────┘                 │
│                                    │                                         │
│                                    │ TRANSACTION                             │
│                                    ▼                                         │
│                     ┌─────────────────────────────────────┐                 │
│                     │         PostgreSQL Database          │                 │
│                     │  ┌───────────┐    ┌───────────┐     │                 │
│                     │  │   users   │    │  outbox   │     │                 │
│                     │  │  (dados)  │    │ (eventos) │     │                 │
│                     │  └───────────┘    └─────┬─────┘     │                 │
│                     └─────────────────────────┼───────────┘                 │
│                                               │                              │
│                                               │ POLLING                      │
│                                               ▼                              │
│                     ┌─────────────────────────────────────┐                 │
│                     │        Relay/Publisher (Node.js)     │                 │
│                     │   Lê outbox → Publica → Atualiza     │                 │
│                     └──────────────┬──────────────────────┘                 │
│                                    │                                         │
│              ┌─────────────────────┼─────────────────────┐                  │
│              │                     │                     │                  │
│              ▼                     ▼                     ▼                  │
│   ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐         │
│   │   SNS Topic      │  │  Kafka Topic 1   │  │  Kafka Topic 2   │         │
│   │ (notifications)  │  │  (user-events)   │  │  (audit-events)  │         │
│   └──────────────────┘  └──────────────────┘  └──────────────────┘         │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Componentes

| Componente | Descrição | Porta |
|------------|-----------|-------|
| **API** | Aplicação Node.js que implementa CRUD de usuários | 3000 |
| **Relay** | Serviço que processa eventos do outbox | - |
| **PostgreSQL** | Banco de dados principal + tabela outbox | 5432 |
| **Kafka** | Message broker com 2 tópicos | 9092 |
| **Kafka UI** | Interface web para visualizar Kafka | 8080 |
| **LocalStack** | Simulador AWS local (SNS/SQS) | 4566 |

## Início Rápido

### Pré-requisitos

- Docker
- Docker Compose

### Executar

```bash
# Clonar/navegar para o diretório do projeto
cd transactional-outbox-demo

# Subir todos os serviços
docker-compose up -d

# Verificar logs
docker-compose logs -f

# Parar serviços
docker-compose down
```

### Testar

```bash
# Executar script de teste
./scripts/test-api.sh

# Ou manualmente:

# Criar usuário
curl -X POST http://localhost:3000/users \
  -H "Content-Type: application/json" \
  -d '{"name": "João", "email": "joao@example.com"}'

# Verificar outbox
curl http://localhost:3000/outbox

# Verificar estatísticas
curl http://localhost:3000/outbox/stats
```

## Endpoints da API

| Método | Endpoint | Descrição |
|--------|----------|-----------|
| GET | `/health` | Health check |
| GET | `/users` | Listar usuários |
| GET | `/users/:id` | Buscar usuário |
| POST | `/users` | Criar usuário |
| PUT | `/users/:id` | Atualizar usuário |
| DELETE | `/users/:id` | Deletar usuário |
| GET | `/outbox` | Listar eventos |
| GET | `/outbox/stats` | Estatísticas |

## Verificar Mensagens

### Kafka UI
Acesse: http://localhost:8080

### SNS/SQS (LocalStack)
```bash
# Listar mensagens na fila SQS
aws --endpoint-url=http://localhost:4566 sqs receive-message \
  --queue-url http://localhost:4566/000000000000/outbox-notifications-queue
```

## Estrutura do Projeto

```
transactional-outbox-demo/
├── docker-compose.yml      # Orquestração de containers
├── api/                    # API de teste
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       └── index.js
├── relay/                  # Publisher/Relay
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       └── index.js
├── scripts/                # Scripts auxiliares
│   ├── init-db.sql
│   ├── init-localstack.sh
│   └── test-api.sh
└── docs/                   # Documentação
    └── ARCHITECTURE.md
```

## Licença

MIT
