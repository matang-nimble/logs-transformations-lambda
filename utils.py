import os
import logging
from typing import Tuple, Optional
import urllib.parse

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def get_output_bucket(event_bucket: Optional[str] = None) -> str:
    """
    Get output bucket from event or environment variable.
    
    Args:
        event_bucket: Bucket specified in event (optional)
        
    Returns:
        Output bucket name
        
    Raises:
        ValueError: If no output bucket is configured
    """
    # output_bucket = event_bucket or os.environ.get('OUTPUT_BUCKET')
    output_bucket = event_bucket or 'dbx-test-data'
    if not output_bucket:
        raise ValueError("Output bucket must be specified in event or OUTPUT_BUCKET environment variable")
    return output_bucket

def parse_s3_url(s3_url: str) -> Tuple[str, str]:
    """
    Extract bucket and key from S3 URL.
    
    Args:
        s3_url: S3 URL in format s3://bucket/key
        
    Returns:
        Tuple of (bucket, key)
        
    Raises:
        ValueError: If URL format is invalid
    """
    if not s3_url.startswith('s3://'):
        raise ValueError("Invalid S3 URL format")
    
    url_parts = s3_url[5:].split('/', 1)
    bucket = url_parts[0]
    key = url_parts[1] if len(url_parts) > 1 else ''
    
    return bucket, key

def decode_s3_key(encoded_key: str) -> str:
    """
    Decode S3 object key from URL encoding.
    
    Args:
        encoded_key: URL-encoded S3 object key
        
    Returns:
        Decoded S3 object key
    """
    return urllib.parse.unquote_plus(encoded_key)

def is_gzip_file(filename: str) -> bool:
    """
    Check if file is a gzip file based on extension.
    
    Args:
        filename: File name or path
        
    Returns:
        True if file ends with .gz
    """
    return filename.lower().endswith('.gz') 