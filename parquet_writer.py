import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from io import BytesIO
from typing import Dict, Any, List, Optional
from datetime import datetime
import os
from utils import logger


def extract_partition_date(data: List[Dict[str, Any]]) -> Optional[datetime]:
    """
    Extract partition date from log data based on ts field.
    
    Args:
        data: List of log records
        
    Returns:
        Datetime object for partitioning, or None if no valid timestamp found
    """
    if not data:
        return None
    
    # Look for timestamp fields in order of preference
    timestamp_fields = ['log_ts', 'ts', 'timestamp', 'log_timestamp']
    
    for record in data:
        for field in timestamp_fields:
            if field in record and record[field]:
                try:
                    timestamp_value = record[field]
                    
                    # Handle string timestamps
                    if isinstance(timestamp_value, str):
                        try:
                            timestamp_value = float(timestamp_value)
                        except ValueError:
                            continue
                    
                    # Convert unix timestamp to datetime
                    if isinstance(timestamp_value, (int, float)):
                        # Handle both seconds and milliseconds unix timestamps
                        if timestamp_value > 1e10:  # milliseconds
                            timestamp_value = timestamp_value / 1000
                        
                        partition_date = datetime.fromtimestamp(timestamp_value)
                        logger.info(f"Using partition date from {field}: {partition_date.strftime('%Y-%m-%d')}")
                        return partition_date
                        
                except (ValueError, OSError, OverflowError) as e:
                    logger.warning(f"Failed to parse timestamp field {field}: {str(e)}")
                    continue
    
    logger.warning("No valid timestamp field found, using current date for partitioning")
    return None


def convert_to_parquet(data: List[Dict[str, Any]]) -> BytesIO:
    """
    Convert flattened data to Parquet format.
    
    Args:
        data: List of flattened dictionaries
        
    Returns:
        BytesIO buffer containing Parquet data
    """
    # Convert to DataFrame
    df = pd.DataFrame(data)
    
    # Handle mixed types and ensure consistent data types
    for column in df.columns:
        # Convert all data to string first to handle mixed types
        df[column] = df[column].astype(str)
        
        # Try to convert to more appropriate types
        if column in ['_line_number']:
            df[column] = pd.to_numeric(df[column], errors='coerce')
        elif column in ['date', '_processed_timestamp']:
            df[column] = pd.to_datetime(df[column], errors='coerce')
        elif column.startswith('ts'):
            df[column] = pd.to_numeric(df[column], errors='coerce')
    
    # Create Parquet file in memory
    buffer = BytesIO()
    
    # Convert DataFrame to PyArrow Table for better control
    table = pa.Table.from_pandas(df)
    
    # Write to Parquet with compression
    pq.write_table(table, buffer, compression='snappy')
    
    # Reset buffer position
    buffer.seek(0)
    
    return buffer


def generate_output_key(
    source_key: str, 
    is_bi_event: bool, 
    timestamp: str,
    partition_date: Optional[datetime] = None
) -> str:
    """
    Generate output S3 key for Parquet file.
    
    Args:
        source_key: Original source file key
        is_bi_event: Whether this is for isBiEvent=true or false
        timestamp: Timestamp string for filename
        partition_date: Date to use for partitioning (from log ts field)
        
    Returns:
        S3 key for output file
    """
    # Use partition_date if provided, otherwise fall back to current time
    partition_dt = partition_date if partition_date else datetime.now()
    bi_event_folder = "isBiEvent=true" if is_bi_event else "isBiEvent=false"
    
    # Single file filename
    base_filename = os.path.splitext(os.path.basename(source_key))[0]
    filename = f"{base_filename}_{timestamp}"
    
    return f"processed/{bi_event_folder}/{partition_dt.year}/{partition_dt.month:02d}/{partition_dt.day:02d}/{partition_dt.hour:02d}/{filename}.parquet"

def upload_parquet_to_s3(
    s3_client, 
    parquet_buffer: BytesIO, 
    bucket: str, 
    key: str
) -> None:
    """
    Upload Parquet buffer to S3.
    
    Args:
        s3_client: Boto3 S3 client
        parquet_buffer: BytesIO buffer containing Parquet data
        bucket: S3 bucket name
        key: S3 object key
    """
    logger.info(f"Uploading Parquet file to s3://{bucket}/{key}")
    
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=parquet_buffer.getvalue(),
        ContentType='application/octet-stream'
    )

def process_and_upload_data(
    s3_client,
    data: List[Dict[str, Any]], 
    output_bucket: str,
    is_bi_event: bool,
    timestamp: str,
    source_key: str = ""
) -> Optional[Dict[str, Any]]:
    """
    Convert data to Parquet and upload to S3.
    
    Args:
        s3_client: Boto3 S3 client
        data: List of records to process
        output_bucket: S3 output bucket
        is_bi_event: Whether this is isBiEvent=true or false data
        timestamp: Timestamp for filename
        source_key: Source file key
        
    Returns:
        Dictionary with upload results
    """
    if not data:
        return None
    
    event_type = "isBiEvent=true" if is_bi_event else "isBiEvent=false"
    logger.info(f"Converting {len(data)} {event_type} records to Parquet...")
    
    # Extract partition date from the data based on ts field
    partition_date = extract_partition_date(data)

    # Convert to Parquet
    parquet_buffer = convert_to_parquet(data)
    
    # Generate output key with partition date from data
    output_key = generate_output_key(
        source_key=source_key,
        is_bi_event=is_bi_event,
        timestamp=timestamp,
        partition_date=partition_date
    )
    
    # Upload to S3
    upload_parquet_to_s3(s3_client, parquet_buffer, output_bucket, output_key)
    
    return {
        'path': f's3://{output_bucket}/{output_key}',
        'records': len(data),
        'type': event_type,
        'partition_date': partition_date.strftime('%Y-%m-%d') if partition_date else None
    } 