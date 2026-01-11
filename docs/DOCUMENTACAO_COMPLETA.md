# Documentação Completa: Implementação do Padrão Transactional Outbox

**Autor**: Manus AI
**Data**: 10 de Janeiro de 2026

## 1. Introdução

Este documento detalha a arquitetura e implementação de uma solução de demonstração para o padrão de design **Transactional Outbox**. O objetivo principal deste padrão é resolver o problema de **dual-write** (escrita dupla) em sistemas distribuídos, garantindo a consistência eventual entre o banco de dados de um serviço e outros sistemas, como message brokers ou APIs externas.

### 1.1. O Problema do Dual-Write

Em uma arquitetura de microsserviços, é comum que um serviço precise atualizar seu próprio banco de dados e, em seguida, notificar outros serviços sobre essa mudança, geralmente publicando um evento em um message broker (como Kafka ou RabbitMQ).

O problema surge quando uma dessas duas operações falha. Considere o seguinte cenário:

1.  O serviço salva os dados em seu banco de dados com sucesso.
2.  O serviço tenta publicar o evento no message broker, mas a publicação falha (por exemplo, devido a uma falha de rede).

Neste caso, o estado do sistema se torna inconsistente. O banco de dados local está atualizado, mas os outros serviços nunca serão notificados da mudança. O inverso também é problemático: se a publicação do evento ocorrer, mas o commit no banco de dados falhar, outros serviços reagirão a uma mudança que, na verdade, nunca foi persistida.

### 1.2. A Solução: Transactional Outbox

O padrão Transactional Outbox resolve esse problema garantindo que a gravação da entidade de negócio e a criação do evento de notificação ocorram na **mesma transação atômica**.

O fluxo é o seguinte:

1.  **Transação Atômica**: Quando uma operação de negócio é executada (ex: criar um usuário), o serviço inicia uma transação no banco de dados. Dentro desta transação, ele faz duas coisas:
    *   Insere/atualiza os dados na tabela de negócio (ex: `users`).
    *   Insere um registro de evento em uma tabela especial chamada `outbox`.
2.  **Commit**: A transação é commitada. Como as duas operações estão na mesma transação, a atomicidade é garantida: ou ambas são bem-sucedidas, ou ambas falham. Nunca teremos um evento no outbox sem a alteração correspondente na tabela de negócio, e vice-versa.
3.  **Relay/Publisher**: Um processo assíncrono separado (o "relay" ou "publisher") monitora a tabela `outbox` em busca de novos eventos.
4.  **Publicação de Eventos**: Ao encontrar novos eventos, o relay os publica no message broker correspondente (Kafka, SNS, etc.).
5.  **Atualização de Status**: Após a publicação bem-sucedida, o relay atualiza o status do evento na tabela `outbox` para `SENT`, garantindo que ele não seja enviado novamente.

Isso transforma o problema de uma transação distribuída (que é complexa e cara) em um sistema de entrega de eventos "pelo menos uma vez" (at-least-once delivery), que é muito mais simples e resiliente.

## 2. Arquitetura da Solução

A solução de demonstração é composta por vários serviços orquestrados com `Docker Compose`.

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

### 2.1. Componentes

| Componente | Tecnologia | Descrição |
| :--- | :--- | :--- |
| **API** | Node.js + Express | Fornece endpoints REST para operações CRUD em usuários. É responsável por executar a lógica de negócio e criar os registros na tabela `outbox` dentro da mesma transação. |
| **Relay** | Node.js | Um processo background que monitora a tabela `outbox`, publica os eventos nos destinos corretos e atualiza seus status. |
| **Banco de Dados** | PostgreSQL | Armazena os dados da aplicação (tabela `users`) e a tabela `outbox`. |
| **Message Broker** | Apache Kafka | Recebe eventos em dois tópicos distintos: `user-events` e `audit-events`. |
| **Notificações** | AWS SNS (via LocalStack) | Recebe eventos no tópico `outbox-notifications`. O LocalStack simula o ambiente AWS localmente. |
| **UI Kafka** | Kafka UI | Uma interface web para visualizar tópicos, mensagens e o estado geral do cluster Kafka. |

## 3. Detalhes da Implementação

### 3.1. Esquema do Banco de Dados (`init-db.sql`)

O coração do padrão reside no banco de dados. Duas tabelas principais são usadas:

**`users`**: Tabela de exemplo para uma entidade de negócio.

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `id` | SERIAL | Chave primária. |
| `name` | VARCHAR | Nome do usuário. |
| `email` | VARCHAR | Email do usuário (único). |
| `version` | INTEGER | Versão do registro, para controle de concorrência otimista. |
| `created_at` | TIMESTAMP | Data de criação. |
| `updated_at` | TIMESTAMP | Data da última atualização. |

**`outbox`**: A tabela que implementa o padrão.

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `id` | SERIAL | Chave primária do evento. |
| `aggregate_type` | VARCHAR | Tipo da entidade (ex: `User`). |
| `aggregate_id` | VARCHAR | ID da entidade (ex: `3`). |
| `event_type` | VARCHAR | Tipo do evento (ex: `UserCreated`). |
| `destination` | VARCHAR | O destino do evento (`sns`, `kafka-user`, `kafka-audit`). |
| `payload` | JSONB | Os dados completos do evento. |
| `status` | VARCHAR | Status do processamento (`PENDING`, `PROCESSING`, `SENT`, `FAILED`). |
| `retry_count` | INTEGER | Contador de tentativas de envio. |

### 3.2. Lógica da API (`api/src/index.js`)

O ponto-chave na API é o uso de transações explícitas (`BEGIN`, `COMMIT`, `ROLLBACK`) para garantir a atomicidade.

**Exemplo (criação de usuário):**

```javascript
// Iniciar transação
await client.query("BEGIN");

// 1. Inserir usuário na tabela principal
const userResult = await client.query(
  `INSERT INTO users (...) VALUES (...) RETURNING *`,
  [...]
);
const user = userResult.rows[0];

// 2. Criar entradas no outbox para todos os destinos
await createOutboxEntries(client, "User", user.id, "UserCreated", payload);

// 3. Commit da transação
await client.query("COMMIT");
```

Se qualquer uma das queries falhar, o bloco `catch` executa um `ROLLBACK`, desfazendo todas as alterações e mantendo o banco de dados consistente.

### 3.3. Lógica do Relay (`relay/src/index.js`)

O relay é um loop contínuo que executa as seguintes etapas:

1.  **Buscar Eventos Pendentes**: O relay busca por eventos com status `PENDING`. Para permitir que múltiplas instâncias do relay rodem em paralelo sem processar o mesmo evento, ele utiliza uma query com `FOR UPDATE SKIP LOCKED`.

    ```sql
    UPDATE outbox
    SET status = 'PROCESSING'
    WHERE id IN (
      SELECT id FROM outbox
      WHERE status = 'PENDING'
      ORDER BY created_at ASC
      LIMIT 100 -- batch size
      FOR UPDATE SKIP LOCKED
    )
    RETURNING *
    ```

    Esta query atomicamente seleciona um lote de eventos `PENDING`, os bloqueia (`FOR UPDATE`), e imediatamente atualiza seu status para `PROCESSING`. Outras instâncias do relay que executarem a mesma query não conseguirão selecionar esses registros bloqueados (`SKIP LOCKED`) e passarão para os próximos disponíveis.

2.  **Publicar Eventos**: Para cada evento, o relay identifica o destino (`sns`, `kafka-user`, `kafka-audit`) e usa o cliente apropriado (AWS SDK ou Kafkajs) para publicar a mensagem.

3.  **Atualizar Status**: 
    *   **Sucesso**: Se a publicação for bem-sucedida, o status do evento é atualizado para `SENT`.
    *   **Falha**: Se a publicação falhar, o contador `retry_count` é incrementado. Se o número de tentativas exceder o limite configurado, o status é alterado para `FAILED` para análise manual. Caso contrário, o status volta para `PENDING` para ser processado novamente no próximo ciclo.

## 4. Guia de Execução e Teste

### 4.1. Pré-requisitos

- Docker
- Docker Compose
- `curl` e `jq` (para testes via linha de comando)
- AWS CLI (opcional, para verificar o LocalStack)

### 4.2. Executando a Aplicação

1.  Navegue até o diretório raiz do projeto.
2.  Execute o comando para subir todos os serviços em modo detached:
    ```bash
    docker-compose up -d
    ```
3.  Aguarde alguns instantes para que todos os contêineres iniciem e os health checks passem. Você pode acompanhar os logs com:
    ```bash
    docker-compose logs -f
    ```

### 4.3. Testando o Fluxo

O projeto inclui um script de teste (`scripts/test-api.sh`) que automatiza a demonstração do fluxo.

```bash
./scripts/test-api.sh
```

O script executa os seguintes passos:

1.  **Cria um novo usuário**: Uma requisição `POST /users` é enviada. A API insere o usuário e 3 eventos (`sns`, `kafka-user`, `kafka-audit`) na tabela `outbox`.
2.  **Verifica o Outbox**: Mostra os eventos com status `PENDING`.
3.  **Aguarda o Relay**: O script pausa por alguns segundos para dar tempo ao relay de processar os eventos.
4.  **Verifica o Outbox Novamente**: Mostra que os eventos agora estão com status `SENT`.

### 4.4. Verificando os Resultados

**Kafka**:

- Abra a interface do Kafka UI em seu navegador: **http://localhost:8080**.
- Navegue até os tópicos `user-events` e `audit-events` para ver as mensagens publicadas pelo relay.

**SNS (LocalStack)**:

- Se você tiver a AWS CLI instalada, pode usar o seguinte comando para consumir mensagens da fila SQS que está inscrita no tópico SNS:

```bash
aws --endpoint-url=http://localhost:4566 sqs receive-message \
  --queue-url http://localhost:4566/000000000000/outbox-notifications-queue
```

## 5. Conclusão

Esta implementação demonstra de forma prática e funcional como o padrão Transactional Outbox pode ser utilizado para construir sistemas distribuídos mais robustos e resilientes. Ao garantir a atomicidade entre a persistência de dados e a criação de eventos, ele elimina a complexidade das transações distribuídas e previne inconsistências de dados, sendo uma ferramenta valiosa na arquitetura de microsserviços moderna.
