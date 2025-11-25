-- Script CQL para configurar o keyspace com replicação no cluster
-- Execute este script no CQLSH após os nós do cluster estarem rodando

-- 1. Criar keyspace com replicação para 2 nós
CREATE KEYSPACE IF NOT EXISTS sensor_analytics
WITH REPLICATION = {
    'class': 'SimpleStrategy',
    'replication_factor': 2 
};

-- 2. Usar o keyspace
USE sensor_analytics;

-- 3. Criar tabela de dados de sensores
CREATE TABLE IF NOT EXISTS sensor_data (
    sensor_id TEXT,
    hour INT,
    date DATE,
    avg_temperatura FLOAT,
    min_temperatura FLOAT,
    max_temperatura FLOAT,
    avg_umidade FLOAT,
    min_umidade FLOAT,
    max_umidade FLOAT,
    avg_pressao FLOAT,
    min_pressao FLOAT,
    max_pressao FLOAT,
    record_count INT,
    PRIMARY KEY (sensor_id, date, hour)
) WITH CLUSTERING ORDER BY (date DESC);

-- 4. Verificar informações do keyspace
SELECT * FROM system_schema.keyspaces WHERE keyspace_name = 'sensor_analytics';

-- 5. Verificar a estratégia de replicação
DESCRIBE KEYSPACE sensor_analytics;

