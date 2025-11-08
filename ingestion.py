import pandas as pd
import time
from azure.storage.blob import BlobServiceClient
import schedule
#import os

#azurite connection: connection string+ creating the blobserviceclient using the connection string + getting a client for the bronze container
conn_string = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
blob_service_client = BlobServiceClient.from_connection_string(conn_string)
container_client = blob_service_client.get_container_client("bronze")

# Read the large Kaggle CSV
kaggle_data_path = "data/click_stream.csv"
full_df = pd.read_csv(kaggle_data_path)
current_index = 0  # Keep track of our position in the DataFrame
chunk_size = 50    # Number of rows to send per batch

def feed_clickstream_data():
    """Reads a chunk from the Kaggle dataset and uploads it to Azurite"""
    global current_index

    # Check if we've reached the end of the dataset
    if current_index >= len(full_df):
        print("Reached end of dataset. Restarting from beginning.")
        current_index = 0

    # Get the next chunk of rows
    chunk_df = full_df.iloc[current_index:current_index + chunk_size]
    current_index += chunk_size

    # Create a file and upload it
    file_name = f"clickstream_batch_{int(time.time())}.csv" # Use timestamp for unique name
    local_file_path = f"./data/{file_name}"
    chunk_df.to_csv(local_file_path, index=False)
    
    with open(local_file_path, "rb") as data:
        container_client.upload_blob(name=file_name, data=data, overwrite=True)
    print(f"Uploaded {file_name} to Azurite! (Rows {current_index-chunk_size} to {current_index})")

# Schedule to run every 2 minutes
schedule.every(2).minutes.do(feed_clickstream_data)

print("Kaggle Clickstream data feeder started...")
while True:
    schedule.run_pending()
    time.sleep(1)