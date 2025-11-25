#!/usr/bin/env python3
"""
Script para gerar dados de sensores em múltiplos formatos.

Este script gera dados simulados de sensores contendo:
- sensor_id: Identificador único do sensor
- timestamp: Horário em que o dado foi produzido
- temperatura: Temperatura em graus Celsius
- umidade: Umidade relativa em porcentagem
- pressao: Pressão atmosférica em hPa

Formatos suportados: parquet, csv, txt, json
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import argparse
import os
from pathlib import Path


def get_project_root() -> Path:
    """
    Encontra o diretório raiz do projeto (onde está o docker-compose.yml).
    
    Returns:
        Path do diretório raiz do projeto
    """
    current = Path(__file__).resolve()
    
    # Procurar pelo diretório raiz (onde está docker-compose.yml)
    for parent in current.parents:
        if (parent / 'docker-compose.yml').exists() or (parent / 'README.md').exists():
            return parent
    
    # Se não encontrar, assumir que o diretório atual do script é o raiz
    # ou voltar 2 níveis (scripts -> projeto)
    return current.parent.parent if current.parent.name == 'scripts' else current.parent


def generate_sensor_data(
    num_sensors: int = 10,
    start_time: datetime = None,
    duration_hours: int = 24,
    output_dir: str = "data",
    output_filename: str = None,
    partitioned: bool = False,
    output_format: str = "parquet"
) -> str:
    """
    Gera dados de sensores em múltiplos formatos.
    
    Args:
        num_sensors: Número de sensores diferentes
        start_time: Data/hora inicial (padrão: agora)
        duration_hours: Duração em horas para gerar dados
        output_dir: Diretório de saída
        output_filename: Nome do arquivo de saída (padrão: sensor_data_YYYYMMDD_HHMMSS.{format})
        partitioned: Se True, particiona por sensor e hora (padrão: False)
        output_format: Formato de saída - parquet, csv, txt, json (padrão: parquet)
    
    Returns:
        Caminho do diretório ou arquivo gerado
    """
    # Configuração padrão
    if start_time is None:
        start_time = datetime.now()
    
    # Criar diretório de saída se não existir
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    
    # Calcular número total de registros (1 por segundo)
    total_seconds = duration_hours * 3600
    total_records = num_sensors * total_seconds
    
    print(f"Gerando {total_records:,} registros para {num_sensors} sensores...")
    print(f"Período: {start_time} até {start_time + timedelta(hours=duration_hours)}")
    print(f"Formato: {output_format.upper()}")
    print(f"Particionamento: {'Ativado (por sensor e hora)' if partitioned else 'Desativado'}")
    
    if partitioned:
        return _generate_partitioned_data(
            num_sensors, start_time, duration_hours, output_dir, output_format
        )
    else:
        return _generate_single_file(
            num_sensors, start_time, duration_hours, output_dir, output_filename, output_format
        )


def _save_dataframe(df: pd.DataFrame, output_path: str, output_format: str) -> None:
    """
    Salva DataFrame no formato especificado.
    
    Args:
        df: DataFrame para salvar
        output_path: Caminho do arquivo de saída
        output_format: Formato (parquet, csv, txt, json)
    """
    if output_format == 'parquet':
        df.to_parquet(
            output_path,
            engine='pyarrow',
            compression='snappy',
            index=False
        )
    elif output_format == 'csv':
        df.to_csv(output_path, index=False)
    elif output_format == 'txt':
        # Formato TXT com separador tabular
        df.to_csv(output_path, sep='\t', index=False)
    elif output_format == 'json':
        # JSON Lines (um objeto JSON por linha)
        df.to_json(output_path, orient='records', lines=True)
    else:
        raise ValueError(f"Formato não suportado: {output_format}. Use: parquet, csv, txt, json")


def _generate_single_file(
    num_sensors: int,
    start_time: datetime,
    duration_hours: int,
    output_dir: str,
    output_filename: str = None,
    output_format: str = "parquet"
) -> str:
    """Gera um único arquivo com todos os dados no formato especificado."""
    total_seconds = duration_hours * 3600
    total_records = num_sensors * total_seconds
    
    # Gerar timestamps (1 registro por segundo por sensor)
    timestamps = []
    sensor_ids = []
    
    for sensor_id in range(1, num_sensors + 1):
        for second in range(total_seconds):
            timestamp = start_time + timedelta(seconds=second)
            timestamps.append(timestamp)
            sensor_ids.append(f"sensor_{sensor_id:03d}")
    
    # Gerar dados simulados
    df = _generate_sensor_values(sensor_ids, timestamps, duration_hours)
    
    # Definir nome do arquivo
    if output_filename is None:
        timestamp_str = start_time.strftime("%Y%m%d_%H%M%S")
        ext = output_format if output_format != 'txt' else 'txt'
        output_filename = f"sensor_data_{timestamp_str}.{ext}"
    else:
        # Garantir que a extensão corresponde ao formato
        base_name = os.path.splitext(output_filename)[0]
        ext = output_format if output_format != 'txt' else 'txt'
        output_filename = f"{base_name}.{ext}"
    
    output_path = os.path.join(output_dir, output_filename)
    
    # Salvar no formato especificado
    _save_dataframe(df, output_path, output_format)
    
    print(f"\nDados gerados com sucesso!")
    print(f"Arquivo: {output_path}")
    print(f"Formato: {output_format.upper()}")
    print(f"Tamanho: {os.path.getsize(output_path) / (1024*1024):.2f} MB")
    print(f"\nPrimeiras linhas:")
    print(df.head(10))
    print(f"\nEstatísticas:")
    print(df.describe())
    
    return output_path


def _generate_partitioned_data(
    num_sensors: int,
    start_time: datetime,
    duration_hours: int,
    output_dir: str,
    output_format: str = "parquet"
) -> str:
    """Gera dados particionados por sensor e por hora no formato especificado."""
    total_files = 0
    total_size = 0
    
    # Determinar extensão do arquivo
    ext = output_format if output_format != 'txt' else 'txt'
    part_filename = f"part-00000.{ext}"
    
    # Processar cada sensor
    for sensor_id in range(1, num_sensors + 1):
        sensor_name = f"sensor_{sensor_id:03d}"
        sensor_dir = os.path.join(output_dir, sensor_name)
        Path(sensor_dir).mkdir(parents=True, exist_ok=True)
        
        # Processar cada hora
        for hour_offset in range(duration_hours):
            hour_start = start_time + timedelta(hours=hour_offset)
            
            # Formato da pasta: YYYY-MM-DD-HH
            hour_folder = hour_start.strftime("%Y-%m-%d-%H")
            hour_dir = os.path.join(sensor_dir, hour_folder)
            Path(hour_dir).mkdir(parents=True, exist_ok=True)
            
            # Gerar dados para esta hora (3600 segundos)
            timestamps = []
            sensor_ids = []
            
            for second in range(3600):
                timestamp = hour_start + timedelta(seconds=second)
                timestamps.append(timestamp)
                sensor_ids.append(sensor_name)
            
            # Gerar valores dos sensores
            df = _generate_sensor_values(sensor_ids, timestamps, 1)
            
            # Salvar arquivo no formato especificado
            output_file = os.path.join(hour_dir, part_filename)
            _save_dataframe(df, output_file, output_format)
            
            total_files += 1
            total_size += os.path.getsize(output_file)
            
            if total_files % 10 == 0:
                print(f"  Processados {total_files} arquivos...")
    
    print(f"\n✓ Dados particionados gerados com sucesso!")
    print(f"  Diretório base: {output_dir}")
    print(f"  Formato: {output_format.upper()}")
    print(f"  Total de arquivos: {total_files}")
    print(f"  Tamanho total: {total_size / (1024*1024):.2f} MB")
    print(f"\n  Estrutura criada:")
    print(f"  {output_dir}/")
    print(f"    ├── sensor_001/")
    print(f"    │   ├── {start_time.strftime('%Y-%m-%d-%H')}/")
    print(f"    │   │   └── {part_filename}")
    print(f"    │   ├── {(start_time + timedelta(hours=1)).strftime('%Y-%m-%d-%H')}/")
    print(f"    │   │   └── {part_filename}")
    print(f"    │   └── ...")
    print(f"    ├── sensor_002/")
    print(f"    │   └── ...")
    print(f"    └── ...")
    
    # Mostrar exemplo de dados
    example_file = os.path.join(
        output_dir,
        "sensor_001",
        start_time.strftime("%Y-%m-%d-%H"),
        part_filename
    )
    if os.path.exists(example_file):
        if output_format == 'parquet':
            df_example = pd.read_parquet(example_file)
        elif output_format == 'csv':
            df_example = pd.read_csv(example_file)
        elif output_format == 'txt':
            df_example = pd.read_csv(example_file, sep='\t')
        elif output_format == 'json':
            df_example = pd.read_json(example_file, lines=True)
        
        print(f"\n  Exemplo de dados (primeiro arquivo):")
        print(f"  {df_example.head(5).to_string()}")
    
    return output_dir


def _generate_sensor_values(
    sensor_ids: list,
    timestamps: list,
    duration_hours: int
) -> pd.DataFrame:
    """Gera valores simulados para os sensores."""
    total_records = len(sensor_ids)
    
    # Gerar dados simulados com variações realistas
    np.random.seed(42)  # Para reprodutibilidade
    
    # Temperatura: varia entre 15°C e 35°C com tendência diária
    base_temp = 25.0
    temp_variation = np.sin(np.linspace(0, 2 * np.pi * duration_hours / 24, total_records)) * 5
    temperatura = base_temp + temp_variation + np.random.normal(0, 2, total_records)
    
    # Umidade: varia entre 40% e 80%, inversamente relacionada à temperatura
    base_humidity = 60.0
    humidity_variation = -temp_variation * 2  # Inverso da temperatura
    umidade = base_humidity + humidity_variation + np.random.normal(0, 5, total_records)
    umidade = np.clip(umidade, 20, 100)  # Limitar entre 20% e 100%
    
    # Pressão: varia entre 980 e 1020 hPa com pequenas variações
    base_pressure = 1013.25  # Pressão atmosférica padrão
    pressao = base_pressure + np.random.normal(0, 10, total_records)
    pressao = np.clip(pressao, 950, 1050)  # Limitar entre 950 e 1050 hPa
    
    # Criar DataFrame
    df = pd.DataFrame({
        'sensor_id': sensor_ids,
        'timestamp': timestamps,
        'temperatura': np.round(temperatura, 2),
        'umidade': np.round(umidade, 2),
        'pressao': np.round(pressao, 2)
    })
    
    # Ordenar por timestamp
    df = df.sort_values('timestamp').reset_index(drop=True)
    
    return df


def main():
    parser = argparse.ArgumentParser(
        description='Gera dados de sensores em múltiplos formatos (parquet, csv, txt, json)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemplos:
  # Gerar dados para 10 sensores, 24 horas (arquivo único, formato Parquet)
  python generate_sensor_data.py --num-sensors 10 --duration 24
  
  # Gerar dados em formato TXT
  python generate_sensor_data.py --num-sensors 10 --duration 24 --format txt
  
  # Gerar dados em formato CSV
  python generate_sensor_data.py --num-sensors 10 --duration 24 --format csv
  
  # Gerar dados particionados por sensor e hora em formato TXT
  python generate_sensor_data.py --num-sensors 5 --duration 24 --partitioned --format txt
  
  # Gerar dados particionados com data específica
  python generate_sensor_data.py --num-sensors 5 --duration 12 --start-time "2024-01-15 00:00:00" --partitioned
  
  # Especificar nome do arquivo de saída (sem particionamento)
  python generate_sensor_data.py --output-file "meus_dados.txt" --format txt
        """
    )
    
    parser.add_argument(
        '--num-sensors',
        type=int,
        default=10,
        help='Número de sensores (padrão: 10)'
    )
    
    parser.add_argument(
        '--duration',
        type=int,
        default=24,
        help='Duração em horas (padrão: 24)'
    )
    
    parser.add_argument(
        '--start-time',
        type=str,
        default=None,
        help='Data/hora inicial no formato "YYYY-MM-DD HH:MM:SS" (padrão: agora)'
    )
    
    parser.add_argument(
        '--output-dir',
        type=str,
        default=None,
        help='Diretório de saída (padrão: data no diretório raiz do projeto)'
    )
    
    parser.add_argument(
        '--output-file',
        type=str,
        default=None,
        help='Nome do arquivo de saída (padrão: sensor_data_YYYYMMDD_HHMMSS.parquet)'
    )
    
    parser.add_argument(
        '--partitioned',
        action='store_true',
        help='Particionar dados por sensor e hora (cria estrutura: sensor_id/hora/part-*.{format})'
    )
    
    parser.add_argument(
        '--format',
        type=str,
        choices=['parquet', 'csv', 'txt', 'json'],
        default='parquet',
        help='Formato de saída: parquet, csv, txt, json (padrão: parquet)'
    )
    
    args = parser.parse_args()
    
    # Determinar diretório de saída (sempre relativo ao raiz do projeto)
    if args.output_dir is None:
        project_root = get_project_root()
        output_dir = str(project_root / 'data')
    else:
        # Se o caminho for absoluto, usar como está
        # Se for relativo, tornar relativo ao raiz do projeto
        if os.path.isabs(args.output_dir):
            output_dir = args.output_dir
        else:
            project_root = get_project_root()
            output_dir = str(project_root / args.output_dir)
    
    # Parse da data inicial
    start_time = None
    if args.start_time:
        try:
            start_time = datetime.strptime(args.start_time, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            print(f"Erro: Formato de data inválido. Use 'YYYY-MM-DD HH:MM:SS'")
            return 1
    
    # Gerar dados
    try:
        generate_sensor_data(
            num_sensors=args.num_sensors,
            start_time=start_time,
            duration_hours=args.duration,
            output_dir=output_dir,
            output_filename=args.output_file,
            partitioned=args.partitioned,
            output_format='txt'
        )
        return 0
    except Exception as e:
        print(f"Erro ao gerar dados: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    exit(main())

