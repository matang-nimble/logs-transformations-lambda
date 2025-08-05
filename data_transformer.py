import json
import gzip
from typing import Dict, Any, List, Tuple
from datetime import datetime
from utils import logger

def decompress_gzip_content(compressed_data: bytes) -> str:
    """
    Decompress gzip data and decode as UTF-8.
    
    Args:
        compressed_data: Gzip compressed bytes
        
    Returns:
        Decompressed and decoded string content
    """
    return gzip.decompress(compressed_data).decode('utf-8')

def process_log_data(file_content: str) -> List[Dict[str, Any]]:
    """
    Process the log file content and flatten nested JSON data.
    
    Args:
        file_content: Raw file content as string
        
    Returns:
        List of flattened dictionaries
    """
    flattened_records = []
    
    for line_num, line in enumerate(file_content.strip().split('\n'), 1):
        if not line.strip():
            continue
            
        try:
            # Parse the main JSON object
            log_entry = json.loads(line)
            
            # Create flattened record starting with top-level fields
            flattened_record = {}
            
            # Add top-level fields (non-log fields)
            for key, value in log_entry.items():
                if key != 'log':
                    flattened_record[key] = value
            
            # Parse and flatten the nested log field if it exists
            if 'log' in log_entry and log_entry['log']:
                flattened_record.update(_flatten_nested_log(log_entry['log'], line_num))
            
            # Add metadata
            flattened_record['_line_number'] = line_num
            flattened_record['_processed_timestamp'] = datetime.utcnow().isoformat()
            
            flattened_records.append(flattened_record)
            
        except json.JSONDecodeError as e:
            logger.warning(f"Failed to parse JSON at line {line_num}: {str(e)}")
            # Store problematic line for debugging
            flattened_records.append({
                '_line_number': line_num,
                '_processed_timestamp': datetime.utcnow().isoformat(),
                '_parse_error': str(e),
                '_raw_line': line
            })
    
    return flattened_records

def _flatten_nested_log(log_content: str, line_num: int) -> Dict[str, Any]:
    """
    Flatten nested log JSON content.
    
    Args:
        log_content: Raw log content string
        line_num: Line number for error reporting
        
    Returns:
        Dictionary with flattened log fields
    """
    flattened_log = {}
    
    log_content = log_content.strip()
    
    # Only attempt JSON parsing if the log content looks like JSON
    if log_content and (log_content.startswith('{') or log_content.startswith('[')):
        try:
            nested_log = json.loads(log_content)
            
            # Add nested log fields with 'log_' prefix to avoid conflicts
            for nested_key, nested_value in nested_log.items():
                # Flatten further if the value is a dict
                if isinstance(nested_value, dict):
                    for sub_key, sub_value in nested_value.items():
                        flattened_log[f'{nested_key}_{sub_key}'] = sub_value
                else:
                    flattened_log[f'{nested_key}'] = nested_value
                    
        except json.JSONDecodeError as e:
            logger.warning(f"Failed to parse nested log JSON at line {line_num}: {str(e)}")
            # Store the raw log string if JSON parsing fails
            flattened_log['raw'] = log_content
    else:
        # Store non-JSON log content as raw text
        if log_content:
            flattened_log['raw'] = log_content
    
    return flattened_log

def separate_by_bi_event(data: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Separate data based on isBiEvent value.
    
    Args:
        data: List of flattened record dictionaries
        
    Returns:
        Tuple of (bi_event_true_data, bi_event_false_data)
    """
    bi_event_true_data = []
    bi_event_false_data = []
    
    for record in data:
        is_bi_event = record.get('isBiEvent', False)
        
        # Handle string representations of boolean
        if isinstance(is_bi_event, str):
            is_bi_event = is_bi_event.lower() == 'true'
        
        if is_bi_event:
            bi_event_true_data.append(record)
        else:
            bi_event_false_data.append(record)
    
    return bi_event_true_data, bi_event_false_data 