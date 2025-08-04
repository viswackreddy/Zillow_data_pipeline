import os
import boto3
import snowflake.connector
from datetime import datetime
import json
from pathlib import Path

class SnowflakeS3Pipeline:
    def __init__(self, config_file='config.json'):
        """
        Initialize the pipeline with configuration
        """
        self.load_config(config_file)
        self.setup_connections()
        
    def load_config(self, config_file):
        """Load configuration from JSON file"""
        with open(config_file) as f:
            self.config = json.load(f)
        
        # Set local download path
        self.download_path = Path.home() / 'Downloads' / 'snowflake_pipeline'
        self.download_path.mkdir(exist_ok=True)
        
    def setup_connections(self):
        """Establish connections to S3 and Snowflake"""
        # AWS S3 connection
        self.s3 = boto3.client(
            's3',
            aws_access_key_id=self.config['aws']['access_key'],
            aws_secret_access_key=self.config['aws']['secret_key'],
            region_name=self.config['aws']['region']
        )
        
        # Snowflake connection
        self.snowflake_conn = snowflake.connector.connect(
            user=self.config['snowflake']['user'],
            password=self.config['snowflake']['password'],
            account=self.config['snowflake']['account'],
            warehouse=self.config['snowflake']['warehouse'],
            database=self.config['snowflake']['database'],
            schema=self.config['snowflake']['schema']
        )
        self.sf_cursor = self.snowflake_conn.cursor()
    
    def download_from_s3(self):
        """Download files from S3 to local storage"""
        print(f"Downloading files from S3 bucket {self.config['s3']['bucket']}")
        objects = self.s3.list_objects_v2(Bucket=self.config['s3']['bucket'])
        
        for obj in objects.get('Contents', []):
            key = obj['Key']
            if key.endswith(('.csv', '.parquet', '.json')):
                local_path = self.download_path / key.split('/')[-1]
                self.s3.download_file(
                    Bucket=self.config['s3']['bucket'],
                    Key=key,
                    Filename=str(local_path)
                print(f"Downloaded {key} to {local_path}")
    
    def setup_snowflake_integration(self):
        """Configure Snowflake storage integration"""
        print("Setting up Snowflake storage integration")
        queries = [
            f"""CREATE OR REPLACE STORAGE INTEGRATION s3_int
                TYPE = EXTERNAL_STAGE
                STORAGE_PROVIDER = S3
                ENABLED = TRUE
                STORAGE_AWS_ROLE_ARN = '{self.config['aws']['role_arn']}'
                STORAGE_ALLOWED_LOCATIONS = ('s3://{self.config['s3']['bucket']}/')""",
                
            f"""CREATE OR REPLACE STAGE s3_stage
                URL = 's3://{self.config['s3']['bucket']}/'
                STORAGE_INTEGRATION = s3_int
                FILE_FORMAT = (TYPE = '{self.config['snowflake']['file_format']}')""",
                
            f"""CREATE OR REPLACE TABLE {self.config['snowflake']['table']} (
                {self.generate_table_columns()}
            )"""
        ]
        
        for query in queries:
            self.sf_cursor.execute(query)
    
    def generate_table_columns(self):
        """Generate table columns from config"""
        return ",\n".join(
            f"{col['name']} {col['type']}" 
            for col in self.config['snowflake']['columns']
        )
    
    def load_to_snowflake(self):
        """Load data from S3 to Snowflake"""
        print("Loading data to Snowflake")
        query = f"""
        COPY INTO {self.config['snowflake']['table']}
        FROM @s3_stage
        FILE_FORMAT = (TYPE = '{self.config['snowflake']['file_format']}')
        """
        
        if self.config['snowflake']['pattern']:
            query += f"\nPATTERN = '{self.config['snowflake']['pattern']}'"
        
        self.sf_cursor.execute(query)
        print(f"Loaded data to {self.config['snowflake']['table']}")
    
    def run_pipeline(self):
        """Execute the complete pipeline"""
        try:
            self.download_from_s3()
            self.setup_snowflake_integration()
            self.load_to_snowflake()
            print("Pipeline completed successfully!")
        except Exception as e:
            print(f"Pipeline failed: {str(e)}")
        finally:
            self.sf_cursor.close()
            self.snowflake_conn.close()

if __name__ == "__main__":
    # Example config (should be in config.json file)
    sample_config = {
        "aws": {
            "access_key": "YOUR_ACCESS_KEY",
            "secret_key": "YOUR_SECRET_KEY",
            "region": "us-east-1",
            "role_arn": "arn:aws:iam::123456789012:role/your-role"
        },
        "s3": {
            "bucket": "your-bucket-name",
            "prefix": "path/to/files/"
        },
        "snowflake": {
            "user": "your_username",
            "password": "your_password",
            "account": "your-account.snowflakecomputing.com",
            "warehouse": "COMPUTE_WH",
            "database": "YOUR_DB",
            "schema": "PUBLIC",
            "table": "YOUR_TABLE",
            "file_format": "PARQUET",
            "pattern": ".*.parquet",
            "columns": [
                {"name": "id", "type": "INTEGER"},
                {"name": "name", "type": "VARCHAR"},
                {"name": "value", "type": "FLOAT"},
                {"name": "created_at", "type": "TIMESTAMP_NTZ"}
            ]
        }
    }
    
    # Save sample config if it doesn't exist
    if not os.path.exists('config.json'):
        with open('config.json', 'w') as f:
            json.dump(sample_config, f, indent=2)
        print("Created config.json template. Please fill in your credentials.")
    else:
        # Run the pipeline
        pipeline = SnowflakeS3Pipeline()
        pipeline.run_pipeline()