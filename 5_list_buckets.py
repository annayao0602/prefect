from prefect import flow, task
from prefect_aws import AwsCredentials
import boto3

# Create an S3 client
s3 = boto3.client('s3')

aws_credentials_block = AwsCredentials.load("nem2p-aws")

@task(log_prints=True)
def get_buckets():
    # Call the list_buckets() method
    response = s3.list_buckets()

    # Iterate through the list of buckets and print their names
    print("S3 Buckets:")
    for bucket in response['Buckets']:
        print(f"- {bucket['Name']}")

@flow(name="S3 Buckets")
def list_buckets():
    get_buckets()

if __name__ == "__main__":
    list_buckets()