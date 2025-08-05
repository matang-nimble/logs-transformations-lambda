import json
from typing import Dict, Any, List, Optional
from utils import logger, decode_s3_key, is_gzip_file

def parse_event(event: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Parse Lambda event and extract files to process.
    Note: Only the first file will be processed by the lambda handler.
    
    Args:
        event: Lambda event dictionary
        
    Returns:
        List of dictionaries with 'bucket' and 'key' fields
    """
    files_to_process = []
    
    if 'Records' in event:
        logger.info("Processing event with Records")
        files_to_process = _parse_records_event(event['Records'])
    else:
        logger.info("Processing manual invocation")
        files_to_process = _parse_manual_event(event)
    
    logger.info(f"Found {len(files_to_process)} files to process")
    return files_to_process

def _parse_records_event(records: List[Dict[str, Any]]) -> List[Dict[str, str]]:
    """
    Parse records from S3 or SQS events.
    
    Args:
        records: List of event records
        
    Returns:
        List of file info dictionaries
    """
    files_to_process = []
    
    for record in records:
        event_source = record.get('eventSource')
        
        if event_source == 'aws:s3':
            files_to_process.extend(_parse_s3_record(record))
        elif event_source == 'aws:sqs':
            files_to_process.extend(_parse_sqs_record(record))
        else:
            logger.warning(f"Unknown event source: {event_source}")
    
    return files_to_process

def _parse_s3_record(record: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Parse S3 event record.
    
    Args:
        record: S3 event record
        
    Returns:
        List of file info dictionaries
    """
    files = []
    
    try:
        bucket_name = record['s3']['bucket']['name']
        object_key = decode_s3_key(record['s3']['object']['key'])
        
        if is_gzip_file(object_key):
            files.append({
                'bucket': bucket_name,
                'key': object_key
            })
            logger.info(f"Found S3 file to process: s3://{bucket_name}/{object_key}")
        else:
            logger.info(f"Skipping non-gz S3 file: s3://{bucket_name}/{object_key}")
    
    except KeyError as e:
        logger.error(f"Missing field in S3 record: {str(e)}")
    
    return files

def _parse_sqs_record(record: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Parse SQS event record (which may contain S3 events).
    
    Args:
        record: SQS event record
        
    Returns:
        List of file info dictionaries
    """
    files = []
    
    try:
        logger.info("Processing SQS event trigger")
        
        # Parse the SQS message body which contains the S3 event
        sqs_body = json.loads(record['body'])
        
        # Handle both direct S3 events and SNS-wrapped S3 events
        s3_records = _extract_s3_records_from_sqs(sqs_body)
        
        for s3_record in s3_records:
            if s3_record.get('eventSource') == 'aws:s3':
                bucket_name = s3_record['s3']['bucket']['name']
                object_key = decode_s3_key(s3_record['s3']['object']['key'])
                
                if is_gzip_file(object_key):
                    files.append({
                        'bucket': bucket_name,
                        'key': object_key
                    })
                    logger.info(f"Found SQS→S3 file to process: s3://{bucket_name}/{object_key}")
                else:
                    logger.info(f"Skipping non-gz SQS→S3 file: s3://{bucket_name}/{object_key}")
    
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse SQS message body: {str(e)}")
    except KeyError as e:
        logger.error(f"Missing expected field in SQS message: {str(e)}")
    
    return files

def _extract_s3_records_from_sqs(sqs_body: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Extract S3 records from SQS message body.
    
    Args:
        sqs_body: Parsed SQS message body
        
    Returns:
        List of S3 event records
    """
    s3_records = []
    
    if 'Records' in sqs_body:
        # Direct S3 events in SQS
        s3_records = sqs_body['Records']
    elif 'Message' in sqs_body:
        # SNS wrapped message
        try:
            sns_message = json.loads(sqs_body['Message'])
            if 'Records' in sns_message:
                s3_records = sns_message['Records']
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse SNS message in SQS: {str(e)}")
    
    return s3_records

def _parse_manual_event(event: Dict[str, Any]) -> List[Dict[str, str]]:
    """
    Parse manual invocation event.
    
    Args:
        event: Manual event dictionary
        
    Returns:
        List of file info dictionaries
    """
    source_bucket = event.get('source_bucket', 'beta-oci-proxit-fluentbit')
    source_key = event.get('source_key', '2025/07/17/11/05niIcM6.gz')
    
    return [{
        'bucket': source_bucket,
        'key': source_key
    }]

def extract_output_bucket(event: Dict[str, Any]) -> Optional[str]:
    """
    Extract output bucket from event.
    
    Args:
        event: Lambda event dictionary
        
    Returns:
        Output bucket name or None if not specified
    """
    return event.get('output_bucket') 