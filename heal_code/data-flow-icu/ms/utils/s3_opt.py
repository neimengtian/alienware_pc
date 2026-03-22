from __future__ import division
import functools
import os
import sys
import pathlib
import boto3
import botocore
import posixpath
from boto3.session import Session
from botocore.client import ClientError, Config as boto_config
from loguru import logger

boto3.setup_default_session(region_name='cn-north-1')


def download_s3_file(config, bucket, local_path):
    s3 = get_s3_client(config)
    try:
        objs_contents = s3.list_objects(Bucket=bucket)['Contents']
        pathlib.Path(local_path).mkdir(parents=True, exist_ok=True) 
        for obj in objs_contents:
            filename = obj['Key']
            if not os.path.exists(f'{local_path}{filename}'):
                s3.download_file(bucket, filename, f'{local_path}{filename}')
    except ClientError as exp:
        raise exp

def update_s3_content(config, content, s3_key, s3_prefix):
    s3 = get_s3_client(config)
    bucket = config.S3_BUCKET_NAME
    try:
        s3.create_bucket(Bucket=bucket)
    except ClientError as exp:
        if 'BucketAlreadyOwnedByYou' not in str(exp):
            raise exp
    with open(f'/tmp/{s3_key}', 'w') as file_obj:
        file_obj.write(content)
    s3.upload_file(f'/tmp/{s3_key}', bucket, f'{s3_prefix}/{s3_key}')
    return f'{config.AWS_ENDPOINT}/{config.S3_BUCKET_NAME}/{s3_prefix}/{s3_key}'

def update_s3(config, file_path, bucket, s3_key):
    s3 = get_s3_client(config)
    try:
        s3.create_bucket(Bucket=bucket)
    except ClientError as exp:
        if 'BucketAlreadyOwnedByYou' not in str(exp):
            raise exp
    s3.upload_file(file_path, bucket, f'{s3_key}')
    
    
def get_s3_client(config):
    " us-east-1 stands for bare metal cluster setting, minio is used instead of aws s3"
    if config.AWS_REGION_NAME == 'us-east-1':
        s3_client = boto3.client(
            's3',
            aws_access_key_id=config.AWS_ACCESS_KEY,
            aws_secret_access_key=config.AWS_SECRET,
            endpoint_url=config.AWS_ENDPOINT,
            config=boto_config(signature_version='s3v4'),
            region_name=config.AWS_REGION_NAME
        )
    else:
        s3_client = boto3.client(
            's3',
            region_name=config.AWS_REGION_NAME
        )
    return s3_client

