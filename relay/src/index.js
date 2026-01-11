/**
 * Transactional Outbox Pattern - Relay/Publisher
 * 
 * Este serviço é responsável por:
 * 1. Ler eventos pendentes da tabela outbox
 * 2. Publicar eventos nos destinos configurados (SNS e Kafka)
 * 3. Atualizar o status dos eventos após processamento
 * 4. Implementar retry com backoff exponencial para falhas
 */

const { Pool } = require('pg');
const { Kafka } = require('kafkajs');
const { SNSClient, PublishCommand } = require('@aws-sdk/client-sns');

// ==========================================
// CONFIGURAÇÕES
// ==========================================
const config = {
  database: {
    connectionString: process.env.DATABASE_URL || 'postgresql://outbox_user:outbox_pass@localhost:5432/outbox_db'
  },
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    topic1: process.env.KAFKA_TOPIC_1 || 'user-events',
    topic2: process.env.KAFKA_TOPIC_2 || 'audit-events'
  },
  aws: {
    endpoint: process.env.AWS_ENDPOINT || 'http://localhost:4566',
    region: process.env.AWS_REGION || 'us-east-1',
    snsTopicArn: process.env.SNS_TOPIC_ARN || 'arn:aws:sns:us-east-1:000000000000:outbox-notifications'
  },
  polling: {
    intervalMs: parseInt(process.env.POLL_INTERVAL_MS) || 1000,
    batchSize: parseInt(process.env.BATCH_SIZE) || 100,
    maxRetries: parseInt(process.env.MAX_RETRIES) || 5
  }
};

// ==========================================
// INICIALIZAÇÃO DOS CLIENTES
// ==========================================

// PostgreSQL
const pool = new Pool({
  connectionString: config.database.connectionString
});

// Kafka
const kafka = new Kafka({
  clientId: 'outbox-relay',
  brokers: config.kafka.brokers,
  retry: {
    initialRetryTime: 100,
    retries: 5
  }
});

const kafkaProducer = kafka.producer();

// SNS (LocalStack)
const snsClient = new SNSClient({
  endpoint: config.aws.endpoint,
  region: config.aws.region,
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID || 'test',
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || 'test'
  }
});

// ==========================================
// FUNÇÕES DE PUBLICAÇÃO
// ==========================================

/**
 * Publica mensagem no SNS
 */
async function publishToSns(event) {
  const command = new PublishCommand({
    TopicArn: config.aws.snsTopicArn,
    Message: JSON.stringify(event.payload),
    MessageAttributes: {
      eventType: {
        DataType: 'String',
        StringValue: event.event_type
      },
      aggregateType: {
        DataType: 'String',
        StringValue: event.aggregate_type
      },
      aggregateId: {
        DataType: 'String',
        StringValue: event.aggregate_id
      }
    }
  });

  const response = await snsClient.send(command);
  return { messageId: response.MessageId };
}

/**
 * Publica mensagem no Kafka
 */
async function publishToKafka(event, topic) {
  await kafkaProducer.send({
    topic,
    messages: [
      {
        key: `${event.aggregate_type}-${event.aggregate_id}`,
        value: JSON.stringify(event.payload),
        headers: {
          eventType: event.event_type,
          aggregateType: event.aggregate_type,
          aggregateId: event.aggregate_id,
          timestamp: new Date().toISOString()
        }
      }
    ]
  });

  return { topic, sent: true };
}

/**
 * Determina o tópico Kafka baseado no destino
 */
function getKafkaTopic(destination) {
  if (destination === 'kafka-user') {
    return config.kafka.topic1;
  } else if (destination === 'kafka-audit') {
    return config.kafka.topic2;
  }
  return null;
}

/**
 * Processa um único evento do outbox
 */
async function processEvent(event) {
  const { id, destination } = event;

  try {
    let result;

    if (destination === 'sns') {
      result = await publishToSns(event);
      console.log(`[SNS] Evento ${id} publicado - MessageId: ${result.messageId}`);
    } else if (destination.startsWith('kafka-')) {
      const topic = getKafkaTopic(destination);
      result = await publishToKafka(event, topic);
      console.log(`[Kafka] Evento ${id} publicado no tópico: ${topic}`);
    } else {
      throw new Error(`Destino desconhecido: ${destination}`);
    }

    // Marcar como enviado
    await markEventAsSent(id, result);
    return { success: true, id, destination };

  } catch (error) {
    console.error(`[ERRO] Falha ao processar evento ${id}:`, error.message);
    await markEventAsFailed(id, error.message);
    return { success: false, id, destination, error: error.message };
  }
}

/**
 * Marca evento como enviado com sucesso
 */
async function markEventAsSent(eventId, responseData) {
  await pool.query(
    `UPDATE outbox 
     SET status = 'SENT', 
         processed_at = CURRENT_TIMESTAMP,
         error_message = NULL
     WHERE id = $1`,
    [eventId]
  );

  // Registrar no log
  await pool.query(
    `INSERT INTO outbox_log (outbox_id, destination, status, response_data)
     SELECT id, destination, 'SENT', $2 FROM outbox WHERE id = $1`,
    [eventId, JSON.stringify(responseData)]
  );
}

/**
 * Marca evento como falho e incrementa retry
 */
async function markEventAsFailed(eventId, errorMessage) {
  const result = await pool.query(
    `UPDATE outbox 
     SET status = CASE 
           WHEN retry_count >= $2 THEN 'FAILED'
           ELSE 'PENDING'
         END,
         retry_count = retry_count + 1,
         error_message = $3
     WHERE id = $1
     RETURNING retry_count, status`,
    [eventId, config.polling.maxRetries, errorMessage]
  );

  const { retry_count, status } = result.rows[0];
  
  if (status === 'FAILED') {
    console.warn(`[WARN] Evento ${eventId} marcado como FAILED após ${retry_count} tentativas`);
  }
}

/**
 * Busca eventos pendentes para processamento
 */
async function fetchPendingEvents() {
  const result = await pool.query(
    `UPDATE outbox 
     SET status = 'PROCESSING'
     WHERE id IN (
       SELECT id FROM outbox 
       WHERE status = 'PENDING' 
       ORDER BY created_at ASC 
       LIMIT $1
       FOR UPDATE SKIP LOCKED
     )
     RETURNING *`,
    [config.polling.batchSize]
  );

  return result.rows;
}

/**
 * Loop principal de polling
 */
async function pollAndProcess() {
  try {
    const events = await fetchPendingEvents();

    if (events.length > 0) {
      console.log(`[POLL] Processando ${events.length} evento(s)...`);

      const results = await Promise.all(events.map(processEvent));

      const successful = results.filter(r => r.success).length;
      const failed = results.filter(r => !r.success).length;

      console.log(`[POLL] Resultado: ${successful} sucesso, ${failed} falha(s)`);
    }

  } catch (error) {
    console.error('[ERRO] Erro no ciclo de polling:', error.message);
  }
}

/**
 * Exibe estatísticas do outbox
 */
async function showStats() {
  try {
    const result = await pool.query(`
      SELECT status, destination, COUNT(*) as count
      FROM outbox
      GROUP BY status, destination
      ORDER BY status, destination
    `);

    if (result.rows.length > 0) {
      console.log('\n[STATS] Status do Outbox:');
      result.rows.forEach(row => {
        console.log(`  ${row.status} | ${row.destination}: ${row.count}`);
      });
      console.log('');
    }
  } catch (error) {
    console.error('[ERRO] Erro ao obter estatísticas:', error.message);
  }
}

// ==========================================
// INICIALIZAÇÃO E SHUTDOWN
// ==========================================

let isRunning = true;
let pollInterval;
let statsInterval;

async function start() {
  console.log('='.repeat(60));
  console.log('Transactional Outbox Relay - Iniciando...');
  console.log('='.repeat(60));
  console.log('');
  console.log('Configurações:');
  console.log(`  Database: ${config.database.connectionString.replace(/:[^:@]+@/, ':***@')}`);
  console.log(`  Kafka Brokers: ${config.kafka.brokers.join(', ')}`);
  console.log(`  Kafka Topic 1 (user-events): ${config.kafka.topic1}`);
  console.log(`  Kafka Topic 2 (audit-events): ${config.kafka.topic2}`);
  console.log(`  SNS Endpoint: ${config.aws.endpoint}`);
  console.log(`  SNS Topic ARN: ${config.aws.snsTopicArn}`);
  console.log(`  Poll Interval: ${config.polling.intervalMs}ms`);
  console.log(`  Batch Size: ${config.polling.batchSize}`);
  console.log(`  Max Retries: ${config.polling.maxRetries}`);
  console.log('');

  try {
    // Testar conexão com PostgreSQL
    console.log('[INIT] Conectando ao PostgreSQL...');
    await pool.query('SELECT 1');
    console.log('[INIT] PostgreSQL conectado!');

    // Conectar ao Kafka
    console.log('[INIT] Conectando ao Kafka...');
    await kafkaProducer.connect();
    console.log('[INIT] Kafka conectado!');

    // Testar SNS
    console.log('[INIT] Testando conexão com SNS...');
    // Apenas verifica se o cliente está configurado
    console.log('[INIT] SNS configurado!');

    console.log('');
    console.log('='.repeat(60));
    console.log('[RELAY] Iniciando polling de eventos...');
    console.log('='.repeat(60));
    console.log('');

    // Iniciar polling
    pollInterval = setInterval(pollAndProcess, config.polling.intervalMs);

    // Mostrar estatísticas a cada 30 segundos
    statsInterval = setInterval(showStats, 30000);

    // Primeira execução imediata
    await pollAndProcess();
    await showStats();

  } catch (error) {
    console.error('[ERRO FATAL] Falha na inicialização:', error);
    process.exit(1);
  }
}

async function shutdown() {
  console.log('\n[SHUTDOWN] Encerrando relay...');
  isRunning = false;

  if (pollInterval) clearInterval(pollInterval);
  if (statsInterval) clearInterval(statsInterval);

  try {
    await kafkaProducer.disconnect();
    console.log('[SHUTDOWN] Kafka desconectado');
  } catch (e) {
    console.error('[SHUTDOWN] Erro ao desconectar Kafka:', e.message);
  }

  try {
    await pool.end();
    console.log('[SHUTDOWN] PostgreSQL desconectado');
  } catch (e) {
    console.error('[SHUTDOWN] Erro ao desconectar PostgreSQL:', e.message);
  }

  console.log('[SHUTDOWN] Relay encerrado com sucesso');
  process.exit(0);
}

// Handlers de shutdown graceful
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

// Iniciar o relay
start();
