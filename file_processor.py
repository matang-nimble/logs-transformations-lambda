from typing import Dict, Any
from datetime import datetime
from data_transformer import (
    decompress_gzip_content, 
    process_log_data, 
    separate_by_bi_event
)
from parquet_writer import process_and_upload_data
from utils import logger

def process_single_file(s3_client, source_bucket: str, source_key: str, output_bucket: str) -> Dict[str, Any]:
    """
    Process a single file from S3.
    
    Args:
        s3_client: Boto3 S3 client
        source_bucket: Source S3 bucket name
        source_key: Source S3 object key
        output_bucket: Output S3 bucket name
        
    Returns:
        Dictionary with processing results
    """
    logger.info(f"Processing single file: s3://{source_bucket}/{source_key}")
    
    # Download and decompress file
    response = s3_client.get_object(Bucket=source_bucket, Key=source_key)
    compressed_data = response['Body'].read()
    file_content = decompress_gzip_content(compressed_data)
    
    # Process and flatten the JSON data
    flattened_data = process_log_data(file_content)
    
    if not flattened_data:
        logger.warning("No data to process")
        return {
            'source': f's3://{source_bucket}/{source_key}',
            'message': 'No data to process',
            'status': 'success',
            'outputs': [],
            'total_records_processed': 0
        }
    
    # Separate data based on isBiEvent value
    bi_event_true_data, bi_event_false_data = separate_by_bi_event(flattened_data)
    
    logger.info(f"Records with isBiEvent=true: {len(bi_event_true_data)}")
    logger.info(f"Records with isBiEvent=false: {len(bi_event_false_data)}")
    
    # Process and upload files for each category
    uploaded_files = []
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    
    # Upload isBiEvent=true data if exists
    true_result = process_and_upload_data(
        s3_client=s3_client,
        data=bi_event_true_data,
        output_bucket=output_bucket,
        is_bi_event=True,
        timestamp=timestamp,
        source_key=source_key
    )
    if true_result:
        uploaded_files.append(true_result)
    
    # Upload isBiEvent=false data if exists
    false_result = process_and_upload_data(
        s3_client=s3_client,
        data=bi_event_false_data,
        output_bucket=output_bucket,
        is_bi_event=False,
        timestamp=timestamp,
        source_key=source_key
    )
    if false_result:
        uploaded_files.append(false_result)
    
    logger.info("Single file processing completed successfully")
    return {
        'source': f's3://{source_bucket}/{source_key}',
        'message': 'File processed successfully',
        'status': 'success',
        'outputs': uploaded_files,
        'total_records_processed': len(flattened_data)
    } 