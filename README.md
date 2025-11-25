# Como rodar?
spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 process_data.py


# Gerador de Dados de Sensores

Este projeto contém um script Python para gerar dados simulados de sensores em formato Parquet.

## Dados Gerados


Cada registro contém:
- `sensor_id`: Identificador único do sensor (ex: sensor_001, sensor_002, ...)
- `timestamp`: Horário em que o dado foi produzido
- `temperatura`: Temperatura em graus Celsius
- `umidade`: Umidade relativa em porcentagem
- `pressao`: Pressão atmosférica em hPa

## Instalação

```bash
pip install -r requirements.txt
```

## Uso

### Uso Básico

Gerar dados para 10 sensores durante 24 horas:

```bash
python generate_sensor_data.py
```

### Opções Disponíveis

```bash
python generate_sensor_data.py --help
```

**Parâmetros:**
- `--num-sensors`: Número de sensores (padrão: 10)
- `--duration`: Duração em horas (padrão: 24)
- `--start-time`: Data/hora inicial no formato "YYYY-MM-DD HH:MM:SS" (padrão: agora)
- `--output-dir`: Diretório de saída (padrão: data)
- `--output-file`: Nome do arquivo de saída (padrão: sensor_data_YYYYMMDD_HHMMSS.parquet)
- `--partitioned`: Particionar dados por sensor e hora (cria estrutura de diretórios)

### Exemplos

```bash
# Gerar dados para 5 sensores durante 1 hora
python generate_sensor_data.py --num-sensors 5 --duration 1

# Gerar dados com data específica
python generate_sensor_data.py --start-time "2024-01-15 00:00:00" --duration 48

# Especificar nome do arquivo
python generate_sensor_data.py --output-file "meus_dados.parquet"

# Gerar dados para 20 sensores durante 7 dias
python generate_sensor_data.py --num-sensors 20 --duration 168

# Gerar dados particionados por sensor e hora
python generate_sensor_data.py --num-sensors 5 --duration 24 --partitioned

# Gerar dados particionados com data específica
python generate_sensor_data.py --num-sensors 10 --duration 12 --start-time "2024-01-15 00:00:00" --partitioned
```

## Particionamento

O script suporta particionamento de dados por sensor e por hora, criando uma estrutura de diretórios otimizada para consultas:

```
data/
  ├── sensor_001/
  │   ├── 2024-01-15-00/
  │   │   └── part-00000.parquet
  │   ├── 2024-01-15-01/
  │   │   └── part-00000.parquet
  │   └── ...
  ├── sensor_002/
  │   ├── 2024-01-15-00/
  │   │   └── part-00000.parquet
  │   └── ...
  └── ...
```

**Vantagens do particionamento:**
- Consultas mais eficientes (ler apenas os dados necessários)
- Otimização para data lakes (S3, HDFS, etc.)
- Facilita processamento paralelo
- Reduz custos de leitura em cloud storage

## Formato dos Dados

Os dados são salvos em formato Parquet com compressão Snappy, otimizado para:
- Armazenamento eficiente
- Leitura rápida
- Compatibilidade com ferramentas de análise de dados (Spark, Pandas, etc.)

## Upload para S3

### Upload de arquivo único

```bash
aws s3 cp data/sensor_data_*.parquet s3://seu-bucket/sensores/
```

### Upload de dados particionados

Para dados particionados, use `sync` para manter a estrutura de diretórios:

```bash
aws s3 sync data/ s3://seu-bucket/sensores/ --exclude "*" --include "*.parquet"
```

Ou usando boto3 em Python:

```python
import boto3
import os
from pathlib import Path

s3 = boto3.client('s3')
bucket_name = 'seu-bucket'

# Upload de arquivo único
s3.upload_file('data/sensor_data_20240115_120000.parquet', 
               bucket_name, 
               'sensores/sensor_data_20240115_120000.parquet')

# Upload de dados particionados (mantém estrutura)
def upload_partitioned_data(local_dir, bucket_name, s3_prefix):
    for root, dirs, files in os.walk(local_dir):
        for file in files:
            if file.endswith('.parquet'):
                local_path = os.path.join(root, file)
                # Manter estrutura relativa
                relative_path = os.path.relpath(local_path, local_dir)
                s3_key = f"{s3_prefix}/{relative_path}".replace('\\', '/')
                s3.upload_file(local_path, bucket_name, s3_key)
                print(f"Uploaded: {s3_key}")

upload_partitioned_data('data', bucket_name, 'sensores')
```

## Infraestrutura com Docker Compose

O projeto inclui um `docker-compose.yml` para subir um cluster Cassandra e MinIO (simulando S3) localmente.

### Serviços Incluídos

- **MinIO**: Simula S3 localmente
  - API: `http://localhost:9000`
  - Console Web: `http://localhost:9001`
  - Credenciais padrão: `minioadmin` / `minioadmin`
  - Bucket `sensores` criado automaticamente

- **Cassandra Cluster**: 3 nós para alta disponibilidade
  - Node 1: `localhost:9042`
  - Node 2: `localhost:9043`
  - Node 3: `localhost:9044`
  - Cluster: `SensorCluster`
  - Replication factor configurável (recomendado: 2 ou 3)

### Como Usar

```bash
# Subir todos os serviços
docker-compose up -d

# Ver logs
docker-compose logs -f

# Ver status dos serviços
docker-compose ps

# Parar serviços
docker-compose down

# Parar e remover volumes (apaga dados)
docker-compose down -v
```

### Configurar Cassandra

Após subir o cluster, configure o keyspace e replication factor:

```bash
# Conectar ao Cassandra
docker exec -it cassandra-1 cqlsh

# Criar keyspace com replication factor 2
CREATE KEYSPACE sensor_analytics 
WITH REPLICATION = {
  'class': 'NetworkTopologyStrategy',
  'datacenter1': 2
};

# Usar o keyspace
USE sensor_analytics;

# Criar tabela de exemplo
CREATE TABLE sensor_data (
    sensor_id text,
    timestamp timestamp,
    temperatura double,
    umidade double,
    pressao double,
    PRIMARY KEY (sensor_id, timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC);
```

### Usar MinIO como S3

Configure o AWS CLI para usar MinIO:

```bash
# Configurar endpoint do MinIO
aws configure set default.s3.signature_version s3v4
aws configure set default.s3.endpoint_url http://localhost:9000

# Ou usar variáveis de ambiente
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
export AWS_ENDPOINT_URL=http://localhost:9000

# Fazer upload para MinIO
aws s3 sync data/ s3://sensores/ --endpoint-url http://localhost:9000 --exclude "*" --include "*.parquet"

# Listar arquivos no MinIO
aws s3 ls s3://sensores/ --recursive --endpoint-url http://localhost:9000
```

### Verificar Status do Cluster

```bash
# Ver status do cluster Cassandra
docker exec -it cassandra-1 nodetool status

# Ver informações do cluster
docker exec -it cassandra-1 nodetool describecluster
```

### Acessar Console MinIO

Abra no navegador: `http://localhost:9001`

- Usuário: `minioadmin`
- Senha: `minioadmin`

### Scripts Auxiliares

```bash
# Configurar Cassandra automaticamente (cria keyspace e tabelas)
./setup_cassandra.sh

# Fazer upload de dados para MinIO
./upload_to_minio.sh [diretório]
# Exemplo: ./upload_to_minio.sh data/
```

### Fluxo Completo de Trabalho

```bash
# 1. Subir infraestrutura
docker-compose up -d

# 2. Aguardar serviços iniciarem (30-60 segundos)
docker-compose ps

# 3. Configurar Cassandra
./setup_cassandra.sh

# 4. Gerar dados de sensores
python generate_sensor_data.py --num-sensors 10 --duration 24 --partitioned

# 5. Fazer upload para MinIO
./upload_to_minio.sh data/

# 6. Verificar no console MinIO
# Acesse: http://localhost:9001
```


# Perguntas de negócio

1 - Qual sensor apresentou a maior variação de temperatura em um dia específico?
