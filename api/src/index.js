/**
 * Transactional Outbox Pattern - API de Teste
 * 
 * Esta API demonstra o padrão Transactional Outbox, onde:
 * 1. Operações de negócio e eventos são salvos na mesma transação
 * 2. Evita o problema de dual-write (escrita dupla inconsistente)
 * 3. Garante consistência eventual entre banco de dados e sistemas de mensageria
 */

const express = require('express');
const { Pool } = require('pg');
const { v4: uuidv4 } = require('uuid');

const app = express();
app.use(express.json());

// Configuração do pool de conexões PostgreSQL
const pool = new Pool({
  connectionString: process.env.DATABASE_URL || 'postgresql://outbox_user:outbox_pass@localhost:5432/outbox_db'
});

// ==========================================
// CONSTANTES DE DESTINO
// ==========================================
const DESTINATIONS = {
  SNS: 'sns',
  KAFKA_USER: 'kafka-user',
  KAFKA_AUDIT: 'kafka-audit'
};

// ==========================================
// FUNÇÕES AUXILIARES
// ==========================================

/**
 * Cria um registro na tabela outbox
 * Esta função deve ser chamada dentro de uma transação
 */
async function createOutboxEntry(client, { aggregateType, aggregateId, eventType, destination, payload }) {
  const query = `
    INSERT INTO outbox (aggregate_type, aggregate_id, event_type, destination, payload, status)
    VALUES ($1, $2, $3, $4, $5, 'PENDING')
    RETURNING id
  `;
  const values = [aggregateType, aggregateId, eventType, destination, JSON.stringify(payload)];
  const result = await client.query(query, values);
  return result.rows[0].id;
}

/**
 * Cria múltiplas entradas no outbox para diferentes destinos
 */
async function createOutboxEntries(client, aggregateType, aggregateId, eventType, payload) {
  const destinations = [DESTINATIONS.SNS, DESTINATIONS.KAFKA_USER, DESTINATIONS.KAFKA_AUDIT];
  
  for (const destination of destinations) {
    await createOutboxEntry(client, {
      aggregateType,
      aggregateId,
      eventType,
      destination,
      payload: {
        ...payload,
        destination,
        timestamp: new Date().toISOString(),
        eventId: uuidv4()
      }
    });
  }
}

// ==========================================
// ROTAS DA API
// ==========================================

/**
 * Health check
 */
app.get('/health', async (req, res) => {
  try {
    await pool.query('SELECT 1');
    res.json({ status: 'healthy', timestamp: new Date().toISOString() });
  } catch (error) {
    res.status(500).json({ status: 'unhealthy', error: error.message });
  }
});

/**
 * Listar todos os usuários
 */
app.get('/users', async (req, res) => {
  try {
    const result = await pool.query('SELECT * FROM users ORDER BY id');
    res.json(result.rows);
  } catch (error) {
    console.error('Erro ao listar usuários:', error);
    res.status(500).json({ error: 'Erro interno do servidor' });
  }
});

/**
 * Buscar usuário por ID
 */
app.get('/users/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const result = await pool.query('SELECT * FROM users WHERE id = $1', [id]);
    
    if (result.rows.length === 0) {
      return res.status(404).json({ error: 'Usuário não encontrado' });
    }
    
    res.json(result.rows[0]);
  } catch (error) {
    console.error('Erro ao buscar usuário:', error);
    res.status(500).json({ error: 'Erro interno do servidor' });
  }
});

/**
 * Criar novo usuário
 * 
 * TRANSACTIONAL OUTBOX:
 * - Insere o usuário na tabela users
 * - Insere eventos na tabela outbox (SNS + 2 Kafka topics)
 * - Tudo na mesma transação, evitando dual-write
 */
app.post('/users', async (req, res) => {
  const client = await pool.connect();
  
  try {
    const { name, email, otherData } = req.body;
    
    if (!name || !email) {
      return res.status(400).json({ error: 'Nome e email são obrigatórios' });
    }
    
    // Iniciar transação
    await client.query('BEGIN');
    
    // 1. Inserir usuário na tabela principal
    const userResult = await client.query(
      `INSERT INTO users (name, email, other_data, version) 
       VALUES ($1, $2, $3, 1) 
       RETURNING *`,
      [name, email, JSON.stringify(otherData || {})]
    );
    const user = userResult.rows[0];
    
    // 2. Criar entradas no outbox para todos os destinos (na mesma transação)
    const eventPayload = {
      userId: user.id,
      name: user.name,
      email: user.email,
      otherData: user.other_data,
      version: user.version,
      action: 'CREATE'
    };
    
    await createOutboxEntries(client, 'User', user.id.toString(), 'UserCreated', eventPayload);
    
    // Commit da transação
    await client.query('COMMIT');
    
    console.log(`Usuário criado: ${user.id} - Eventos adicionados ao outbox`);
    
    res.status(201).json({
      message: 'Usuário criado com sucesso',
      user,
      outboxInfo: 'Eventos criados para SNS, Kafka-User e Kafka-Audit'
    });
    
  } catch (error) {
    await client.query('ROLLBACK');
    console.error('Erro ao criar usuário:', error);
    
    if (error.code === '23505') {
      return res.status(409).json({ error: 'Email já cadastrado' });
    }
    
    res.status(500).json({ error: 'Erro interno do servidor' });
  } finally {
    client.release();
  }
});

/**
 * Atualizar usuário existente
 * 
 * TRANSACTIONAL OUTBOX:
 * - Atualiza o usuário incrementando a versão
 * - Insere eventos de atualização no outbox
 * - Tudo na mesma transação
 */
app.put('/users/:id', async (req, res) => {
  const client = await pool.connect();
  
  try {
    const { id } = req.params;
    const { name, email, otherData } = req.body;
    
    // Iniciar transação
    await client.query('BEGIN');
    
    // 1. Buscar usuário atual para verificar existência e obter versão
    const currentUser = await client.query('SELECT * FROM users WHERE id = $1 FOR UPDATE', [id]);
    
    if (currentUser.rows.length === 0) {
      await client.query('ROLLBACK');
      return res.status(404).json({ error: 'Usuário não encontrado' });
    }
    
    const oldVersion = currentUser.rows[0].version;
    const newVersion = oldVersion + 1;
    
    // 2. Atualizar usuário com nova versão
    const updateResult = await client.query(
      `UPDATE users 
       SET name = COALESCE($1, name), 
           email = COALESCE($2, email), 
           other_data = COALESCE($3, other_data),
           version = $4
       WHERE id = $5 
       RETURNING *`,
      [name, email, otherData ? JSON.stringify(otherData) : null, newVersion, id]
    );
    const user = updateResult.rows[0];
    
    // 3. Criar entradas no outbox
    const eventPayload = {
      userId: user.id,
      name: user.name,
      email: user.email,
      otherData: user.other_data,
      oldVersion,
      newVersion: user.version,
      action: 'UPDATE'
    };
    
    await createOutboxEntries(client, 'User', user.id.toString(), 'UserUpdated', eventPayload);
    
    // Commit da transação
    await client.query('COMMIT');
    
    console.log(`Usuário atualizado: ${user.id} - Versão: ${oldVersion} -> ${newVersion}`);
    
    res.json({
      message: 'Usuário atualizado com sucesso',
      user,
      outboxInfo: 'Eventos de atualização criados para SNS, Kafka-User e Kafka-Audit'
    });
    
  } catch (error) {
    await client.query('ROLLBACK');
    console.error('Erro ao atualizar usuário:', error);
    
    if (error.code === '23505') {
      return res.status(409).json({ error: 'Email já cadastrado' });
    }
    
    res.status(500).json({ error: 'Erro interno do servidor' });
  } finally {
    client.release();
  }
});

/**
 * Deletar usuário
 * 
 * TRANSACTIONAL OUTBOX:
 * - Remove o usuário
 * - Insere eventos de deleção no outbox
 */
app.delete('/users/:id', async (req, res) => {
  const client = await pool.connect();
  
  try {
    const { id } = req.params;
    
    // Iniciar transação
    await client.query('BEGIN');
    
    // 1. Buscar usuário antes de deletar
    const currentUser = await client.query('SELECT * FROM users WHERE id = $1 FOR UPDATE', [id]);
    
    if (currentUser.rows.length === 0) {
      await client.query('ROLLBACK');
      return res.status(404).json({ error: 'Usuário não encontrado' });
    }
    
    const user = currentUser.rows[0];
    
    // 2. Deletar usuário
    await client.query('DELETE FROM users WHERE id = $1', [id]);
    
    // 3. Criar entradas no outbox
    const eventPayload = {
      userId: user.id,
      name: user.name,
      email: user.email,
      version: user.version,
      action: 'DELETE'
    };
    
    await createOutboxEntries(client, 'User', user.id.toString(), 'UserDeleted', eventPayload);
    
    // Commit da transação
    await client.query('COMMIT');
    
    console.log(`Usuário deletado: ${user.id}`);
    
    res.json({
      message: 'Usuário deletado com sucesso',
      deletedUser: user,
      outboxInfo: 'Eventos de deleção criados para SNS, Kafka-User e Kafka-Audit'
    });
    
  } catch (error) {
    await client.query('ROLLBACK');
    console.error('Erro ao deletar usuário:', error);
    res.status(500).json({ error: 'Erro interno do servidor' });
  } finally {
    client.release();
  }
});

/**
 * Listar eventos pendentes no outbox (para debug/monitoramento)
 */
app.get('/outbox', async (req, res) => {
  try {
    const { status, destination, limit = 50 } = req.query;
    
    let query = 'SELECT * FROM outbox';
    const conditions = [];
    const values = [];
    
    if (status) {
      values.push(status);
      conditions.push(`status = $${values.length}`);
    }
    
    if (destination) {
      values.push(destination);
      conditions.push(`destination = $${values.length}`);
    }
    
    if (conditions.length > 0) {
      query += ' WHERE ' + conditions.join(' AND ');
    }
    
    query += ` ORDER BY created_at DESC LIMIT $${values.length + 1}`;
    values.push(parseInt(limit));
    
    const result = await pool.query(query, values);
    
    // Estatísticas
    const statsResult = await pool.query(`
      SELECT 
        status, 
        destination,
        COUNT(*) as count 
      FROM outbox 
      GROUP BY status, destination
      ORDER BY status, destination
    `);
    
    res.json({
      events: result.rows,
      stats: statsResult.rows,
      total: result.rows.length
    });
  } catch (error) {
    console.error('Erro ao listar outbox:', error);
    res.status(500).json({ error: 'Erro interno do servidor' });
  }
});

/**
 * Estatísticas do outbox
 */
app.get('/outbox/stats', async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT 
        status,
        destination,
        COUNT(*) as count,
        MIN(created_at) as oldest,
        MAX(created_at) as newest
      FROM outbox
      GROUP BY status, destination
      ORDER BY status, destination
    `);
    
    const totalPending = await pool.query(
      "SELECT COUNT(*) as count FROM outbox WHERE status = 'PENDING'"
    );
    
    res.json({
      byStatusAndDestination: result.rows,
      totalPending: parseInt(totalPending.rows[0].count)
    });
  } catch (error) {
    console.error('Erro ao obter estatísticas:', error);
    res.status(500).json({ error: 'Erro interno do servidor' });
  }
});

// ==========================================
// INICIALIZAÇÃO DO SERVIDOR
// ==========================================
const PORT = process.env.PORT || 3000;

app.listen(PORT, '0.0.0.0', () => {
  console.log('='.repeat(50));
  console.log('Transactional Outbox API');
  console.log('='.repeat(50));
  console.log(`Servidor rodando na porta ${PORT}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
  console.log('');
  console.log('Endpoints disponíveis:');
  console.log('  GET    /users          - Listar usuários');
  console.log('  GET    /users/:id      - Buscar usuário');
  console.log('  POST   /users          - Criar usuário');
  console.log('  PUT    /users/:id      - Atualizar usuário');
  console.log('  DELETE /users/:id      - Deletar usuário');
  console.log('  GET    /outbox         - Listar eventos pendentes');
  console.log('  GET    /outbox/stats   - Estatísticas do outbox');
  console.log('='.repeat(50));
});
