import psycopg2
import os

# Approach 1 (1-line, run with: uv run --env-file .env.local python walmart_dataset/load_data.py)
conn_string = os.environ["DATABASE_URL_UNPOOLED"].replace("/neondb?", "/walmart_db?")

# Approach 2 (3-line, requires: pip install python-dotenv)
# from dotenv import load_dotenv
# load_dotenv(os.path.join(os.path.dirname(os.path.dirname(__file__)), ".env.local"))
# conn_string = os.getenv("DATABASE_URL_UNPOOLED").replace("/neondb?", "/walmart_db?")


# CSV files mapping to tables
csv_files = {
    "customers.csv": "raw.customers",
    "stores.csv": "raw.stores",
    "products.csv": "raw.products",
    "employees.csv": "raw.employees",
    "orders.csv": "raw.orders",
    "order_items.csv": "raw.order_items",
}

data_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")

try:
    # Connect to the database
    conn = psycopg2.connect(conn_string)
    cursor = conn.cursor()
    
    # Load each CSV file into its corresponding table
    for csv_file, table_name in csv_files.items():
        csv_path = os.path.join(data_dir, csv_file)
        
        if os.path.exists(csv_path):
            print(f"Loading {csv_file} into {table_name}...")
            cursor.execute(f"TRUNCATE TABLE {table_name};")

            with open(csv_path, 'r') as f:
                cursor.copy_expert(f"COPY {table_name} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)", f)
            
            conn.commit()
            print(f"✓ Successfully loaded {csv_file}")
        else:
            print(f"✗ File not found: {csv_path}")
    
    cursor.close()
    conn.close()
    print("\n✓ All data loaded successfully!")
    
except Exception as e:
    print(f"Error: {e}")
    if conn:
        conn.rollback()
        conn.close()
