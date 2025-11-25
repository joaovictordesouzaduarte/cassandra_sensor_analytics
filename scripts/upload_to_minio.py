#!/usr/bin/env python3
"""
Script para fazer upload de arquivos Parquet do diretório 'data' para o MinIO.

Este script:
- Procura todos os arquivos .parquet no diretório 'data' (recursivamente)
- Faz upload de cada arquivo para o bucket especificado no MinIO
- Mantém a estrutura de diretórios no bucket
"""

import os
import argparse
from pathlib import Path
import boto3
from botocore.exceptions import ClientError
from botocore.config import Config


def upload_to_minio(
    data_dir: str = "data",
    bucket_name: str = "sensores",
    endpoint_url: str = "http://localhost:9000",
    access_key: str = "minioadmin",
    secret_key: str = "minioadmin",
    recursive: bool = True
) -> int:
    """
    Faz upload de todos os arquivos Parquet do diretório para o MinIO.
    
    Args:
        data_dir: Diretório contendo os arquivos Parquet
        bucket_name: Nome do bucket no MinIO
        endpoint_url: URL do endpoint MinIO
        access_key: Chave de acesso
        secret_key: Chave secreta
        recursive: Se True, procura arquivos recursivamente em subdiretórios
    
    Returns:
        Número de arquivos enviados com sucesso
    """
    print(f"\n{'='*60}")
    print("Fazendo upload para MinIO...")
    print(f"{'='*60}")
    print(f"Diretório: {data_dir}")
    print(f"Bucket: {bucket_name}")
    print(f"Endpoint: {endpoint_url}")
    print()
    
    # Verificar se o diretório existe
    if not os.path.isdir(data_dir):
        print(f"Erro: Diretório '{data_dir}' não encontrado!")
        return 0
    
    # Configurar cliente S3/MinIO
    try:
        s3_client = boto3.client(
            's3',
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(signature_version='s3v4')
        )
        print("✓ Cliente S3/MinIO configurado")
    except Exception as e:
        print(f"Erro ao configurar cliente S3/MinIO: {e}")
        return 0
    
    # Verificar se o bucket existe, criar se não existir
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"✓ Bucket '{bucket_name}' encontrado")
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == '404':
            try:
                s3_client.create_bucket(Bucket=bucket_name)
                print(f"✓ Bucket '{bucket_name}' criado")
            except Exception as create_error:
                print(f"Erro ao criar bucket: {create_error}")
                return 0
        else:
            print(f"Erro ao acessar bucket: {e}")
            return 0
    
    # Encontrar todos os arquivos Parquet
    parquet_files = []
    if recursive:
        for root, dirs, files in os.walk(data_dir):
            for file in files:
                if file.endswith('.txt'):
                    file_path = os.path.join(root, file)
                    parquet_files.append(file_path)
    else:
        parquet_files = [
            os.path.join(data_dir, f) 
            for f in os.listdir(data_dir) 
            if f.endswith('.txt')
        ]
    
    if not parquet_files:
        print(f"⚠ Nenhum arquivo .parquet encontrado em '{data_dir}'")
        return 0
    
    print(f"Encontrados {len(parquet_files)} arquivo(s) .parquet")
    print()
    
    # Fazer upload de cada arquivo
    uploaded_count = 0
    failed_count = 0
    total_size = 0
    
    for i, file_path in enumerate(parquet_files, 1):
        try:
            # Calcular caminho relativo para manter estrutura no bucket
            rel_path = os.path.relpath(file_path, data_dir)
            # Usar barras normais para o caminho no S3
            s3_key = rel_path.replace(os.sep, '/')
            
            file_size = os.path.getsize(file_path)
            total_size += file_size
            
            print(f"[{i}/{len(parquet_files)}] Enviando: {rel_path} ({file_size / 1024:.2f} KB)", end=" ... ")
            
            # Fazer upload
            s3_client.upload_file(
                file_path,
                bucket_name,
                s3_key,
                ExtraArgs={'ContentType': 'application/octet-stream'}
            )
            
            print("✓")
            uploaded_count += 1
            
        except Exception as e:
            print(f"✗ Erro: {e}")
            failed_count += 1
    
    # Resumo
    print()
    print(f"{'='*60}")
    print("Resumo do upload:")
    print(f"  ✓ Enviados com sucesso: {uploaded_count}")
    if failed_count > 0:
        print(f"  ✗ Falhas: {failed_count}")
    print(f"  📦 Tamanho total: {total_size / (1024*1024):.2f} MB")
    print(f"{'='*60}")
    
    return uploaded_count


def main():
    parser = argparse.ArgumentParser(
        description='Faz upload de arquivos Parquet para o MinIO',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemplos:
  # Upload básico (usa padrões: data/, bucket sensores, localhost:9000)
  python upload_to_minio.py
  
  # Especificar diretório diferente
  python upload_to_minio.py --data-dir meus_dados
  
  # Especificar bucket e credenciais
  python upload_to_minio.py --bucket meus_sensores --access-key admin --secret-key senha123
  
  # Especificar endpoint do MinIO
  python upload_to_minio.py --endpoint http://minio:9000
  
  # Apenas arquivos no diretório raiz (sem recursão)
  python upload_to_minio.py --no-recursive
        """
    )
    
    parser.add_argument(
        '--data-dir',
        type=str,
        default='data',
        help='Diretório contendo os arquivos Parquet (padrão: data)'
    )
    
    parser.add_argument(
        '--bucket',
        type=str,
        default='sensores',
        help='Nome do bucket no MinIO (padrão: sensores)'
    )
    
    parser.add_argument(
        '--endpoint',
        type=str,
        default='http://localhost:9000',
        help='Endpoint do MinIO (padrão: http://localhost:9000)'
    )
    
    parser.add_argument(
        '--access-key',
        type=str,
        default='minioadmin',
        help='Chave de acesso do MinIO (padrão: minioadmin)'
    )
    
    parser.add_argument(
        '--secret-key',
        type=str,
        default='minioadmin',
        help='Chave secreta do MinIO (padrão: minioadmin)'
    )
    
    parser.add_argument(
        '--no-recursive',
        action='store_true',
        help='Não procurar arquivos recursivamente em subdiretórios'
    )
    
    args = parser.parse_args()
    
    try:
        uploaded = upload_to_minio(
            data_dir=args.data_dir,
            bucket_name=args.bucket,
            endpoint_url=args.endpoint,
            access_key=args.access_key,
            secret_key=args.secret_key,
            recursive=not args.no_recursive
        )
        
        if uploaded > 0:
            print(f"\n✓ Upload concluído! {uploaded} arquivo(s) enviado(s) com sucesso.")
            return 0
        else:
            print("\n⚠ Nenhum arquivo foi enviado.")
            return 1
            
    except KeyboardInterrupt:
        print("\n\n⚠ Upload interrompido pelo usuário.")
        return 1
    except Exception as e:
        print(f"\n✗ Erro durante o upload: {e}")
        import traceback
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    exit(main())

