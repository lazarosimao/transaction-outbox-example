-- ==========================================
-- Transactional Outbox Pattern - Database Schema
-- ==========================================

-- Tabela principal de usuários (exemplo de entidade de negócio)
CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    other_data JSONB,
    version INTEGER DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela Outbox para garantir entrega de eventos
-- Esta tabela armazena eventos que precisam ser publicados
CREATE TABLE IF NOT EXISTS outbox (
    id SERIAL PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,      -- Tipo da entidade (ex: 'User', 'Order')
    aggregate_id VARCHAR(100) NOT NULL,        -- ID da entidade
    event_type VARCHAR(100) NOT NULL,          -- Tipo do evento (ex: 'UserCreated', 'UserUpdated')
    destination VARCHAR(50) NOT NULL,          -- Destino: 'sns', 'kafka-user', 'kafka-audit'
    payload JSONB NOT NULL,                    -- Dados do evento em JSON
    status VARCHAR(20) DEFAULT 'PENDING',      -- Status: PENDING, PROCESSING, SENT, FAILED
    retry_count INTEGER DEFAULT 0,             -- Contador de tentativas
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP,
    error_message TEXT
);

-- Índices para otimização de consultas do relay
CREATE INDEX idx_outbox_status ON outbox(status);
CREATE INDEX idx_outbox_created_at ON outbox(created_at);
CREATE INDEX idx_outbox_destination ON outbox(destination);

-- Tabela para log de eventos processados (para auditoria)
CREATE TABLE IF NOT EXISTS outbox_log (
    id SERIAL PRIMARY KEY,
    outbox_id INTEGER NOT NULL,
    destination VARCHAR(50) NOT NULL,
    status VARCHAR(20) NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    response_data JSONB
);

-- Função para atualizar timestamp de updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Trigger para atualizar updated_at automaticamente
CREATE TRIGGER update_users_updated_at 
    BEFORE UPDATE ON users 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();

-- Inserir alguns dados de exemplo
INSERT INTO users (name, email, other_data) VALUES 
    ('João Silva', 'joao@example.com', '{"department": "TI", "role": "Developer"}'),
    ('Maria Santos', 'maria@example.com', '{"department": "RH", "role": "Manager"}');

-- Comentários para documentação
COMMENT ON TABLE outbox IS 'Tabela de eventos pendentes para publicação (Transactional Outbox Pattern)';
COMMENT ON COLUMN outbox.aggregate_type IS 'Tipo da entidade de negócio relacionada ao evento';
COMMENT ON COLUMN outbox.aggregate_id IS 'Identificador único da entidade';
COMMENT ON COLUMN outbox.event_type IS 'Tipo do evento de domínio';
COMMENT ON COLUMN outbox.destination IS 'Destino do evento: sns, kafka-user, kafka-audit';
COMMENT ON COLUMN outbox.payload IS 'Dados completos do evento em formato JSON';
COMMENT ON COLUMN outbox.status IS 'Status do processamento: PENDING, PROCESSING, SENT, FAILED';
