import os

import pyarrow.fs as pafs
from dotenv import load_dotenv


load_dotenv()


def get_r2_filesystem() -> pafs.S3FileSystem:
    """Create an authenticated connection to Cloudflare R2."""

    account_id = os.getenv("R2_ACCOUNT_ID")
    access_key = os.getenv("R2_ACCESS_KEY_ID")
    secret_key = os.getenv("R2_SECRET_ACCESS_KEY")

    if not all([account_id, access_key, secret_key]):
        raise ValueError("Missing required Cloudflare R2 credentials.")

    return pafs.S3FileSystem(
        access_key=access_key,
        secret_key=secret_key,
        region="auto",
        endpoint_override=f"{account_id}.r2.cloudflarestorage.com",
        scheme="https",
    )


def get_r2_bucket() -> str:
    """Return the configured R2 bucket name."""

    bucket = os.getenv("R2_BUCKET_NAME")

    if not bucket:
        raise ValueError("Missing R2_BUCKET_NAME configuration.")

    return bucket


def test_r2_storage() -> None:
    """Test writing, reading, and deleting an object in R2."""

    filesystem = get_r2_filesystem()
    bucket = get_r2_bucket()

    object_path = f"{bucket}/connectivity-test.txt"
    test_content = b"AML Data Platform - R2 connectivity verified."

    # Upload
    with filesystem.open_output_stream(object_path) as stream:
        stream.write(test_content)

    # Read
    with filesystem.open_input_file(object_path) as stream:
        retrieved_content = stream.read()

    if retrieved_content != test_content:
        raise RuntimeError("R2 content verification failed.")

    # Delete
    filesystem.delete_file(object_path)

    print("R2 upload: successful")
    print("R2 download: successful")
    print("R2 content verification: successful")
    print("R2 cleanup: successful")
