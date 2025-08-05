import json
from event_processor import parse_event, extract_output_bucket
from file_processor import process_single_file
from utils import get_output_bucket, logger

def lambda_handler(event, context):
    """
    Simplified Lambda handler that processes a single log file.
    
    Supports:
    - S3 Event Triggers (automatic)
    - Manual invocation
    
    Environment variables:
    - OUTPUT_BUCKET: S3 bucket for output files
    """
    try:
        # Import boto3 (provided by Lambda runtime)
        import boto3
        s3_client = boto3.client('s3')
        
        # Parse event to get files to process
        files_to_process = parse_event(event)
        
        if not files_to_process:
            logger.warning("No files to process")
            return {
                'statusCode': 200,
                'body': json.dumps({'message': 'No files to process'})
            }
        
        # Get output bucket
        event_output_bucket = extract_output_bucket(event)
        output_bucket = get_output_bucket(event_output_bucket)
        logger.info(f"Output bucket: {output_bucket}")
        
        # Process only the first file
        file_info = files_to_process[0]
        if len(files_to_process) > 1:
            logger.warning(f"Multiple files detected ({len(files_to_process)}), processing only the first one: {file_info['key']}")
        
        result = process_single_file(
            s3_client=s3_client,
            source_bucket=file_info['bucket'],
            source_key=file_info['key'],
            output_bucket=output_bucket
        )
        
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'File processed successfully',
                'result': result
            })
        }
        
    except Exception as e:
        logger.error(f"Error in lambda_handler: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'error': str(e),
                'message': 'Failed to process file'
            })
        } 