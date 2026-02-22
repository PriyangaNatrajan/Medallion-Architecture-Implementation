# Databricks notebook source
# DBTITLE 1,Cell 1
# Bronze Layer Ingestion - Download AdventureWorks CSVs to Unity Catalog Volume
import urllib.request
import os

# Define source URLs (using olafusimichael/AdventureWorksCSV repo)
base_url = "https://raw.githubusercontent.com/olafusimichael/AdventureWorksCSV/main/"
tables = {
    "customer": "Sales Customer.csv",
    "product": "Production Product.csv",
    "product_category": "Production ProductCategory.csv",
    "sales_order_header": "Sales SalesOrderHeader.csv",
    "sales_order_detail": "Sales SalesOrderDetail.csv"
}

# Define target Volume path (using Unity Catalog Volumes instead of DBFS)
target_base_path = "/Volumes/workspace/default/medallion/bronze"

# Create target directory if it doesn't exist
os.makedirs(target_base_path, exist_ok=True)

for table_name, file_name in tables.items():
    source_url = f"{base_url}{file_name.replace(' ', '%20')}"
    target_dir = os.path.join(target_base_path, table_name)
    os.makedirs(target_dir, exist_ok=True)
    target_file = os.path.join(target_dir, f"{table_name}.csv")
    
    print(f"Downloading {table_name} from {source_url}...")
    try:
        urllib.request.urlretrieve(source_url, target_file)
        print(f"✅ Saved to {target_file}")
        
        # Verify file size
        size = os.path.getsize(target_file)
        print(f"   Size: {size / 1024:.2f} KB")
        
    except Exception as e:
        print(f"❌ Error downloading {table_name}: {e}")

print("\nAll downloads completed.")

# Verify files in Volume
display(dbutils.fs.ls("/Volumes/workspace/default/medallion/bronze"))