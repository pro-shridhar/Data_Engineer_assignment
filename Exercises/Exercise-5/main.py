import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy import Integer, String, Float, DateTime, Boolean
from sqlalchemy.dialects.mysql import VARCHAR
import numpy as np
import glob


def map_mysql_types(df, default_varchar_len=100):

    dtype_map = {}

    for col, dtype in df.dtypes.items():
        if pd.api.types.is_integer_dtype(dtype):
            dtype_map[col] = Integer()
        elif pd.api.types.is_float_dtype(dtype):
            dtype_map[col] = Float()
        elif pd.api.types.is_bool_dtype(dtype):
            dtype_map[col] = Boolean()
        elif pd.api.types.is_datetime64_any_dtype(dtype):
            dtype_map[col] = DateTime()
        else:
            # For object, string, mixed columns → use VARCHAR
            max_len = df[col].astype(str).map(len).max()
            # cap max length for safety
            if pd.isna(max_len) or max_len == 0:
                max_len = default_varchar_len
            elif max_len > default_varchar_len:
                max_len = default_varchar_len
            dtype_map[col] = VARCHAR(int(max_len))

    return dtype_map


def read_store(con):

    dir_path = "./data/"

    for files in glob.glob("./data/*.csv"):
        file_path = files.split('/')
        file_name = file_path.pop()
        table_name = file_name.split(".")[0]
        
        df = pd.read_csv(dir_path+file_name)

        df.columns = (df.columns.str.strip().str.lower())

        dtype_map = map_mysql_types(df)
        
        df.to_sql(table_name, con=con, if_exists='replace', index=False, dtype=dtype_map)


def build_schema(engine):

    with engine.connect() as conn:
    # Primary Keys
        conn.execute(text("ALTER TABLE transactions ADD PRIMARY KEY (transaction_id);"))
        conn.execute(text("ALTER TABLE accounts ADD PRIMARY KEY (customer_id);"))
        conn.execute(text("ALTER TABLE products ADD PRIMARY KEY (product_id);"))

        # Foreign Keys
        conn.execute(text("""
            ALTER TABLE transactions 
            ADD CONSTRAINT fk_product 
            FOREIGN KEY (product_id) REFERENCES products(product_id)
            ON DELETE CASCADE
            ON UPDATE CASCADE;
        """))

        conn.execute(text("""
            ALTER TABLE transactions 
            ADD CONSTRAINT fk_account 
            FOREIGN KEY (account_id) REFERENCES accounts(customer_id)
            ON DELETE CASCADE
            ON UPDATE CASCADE;
        """))

    conn.commit()


def main():
    # host = "localhost"
    # database = "firstDB"
    # user = "root"
    # pas = "Appu1234"

    # engine = create_engine(f"mysql+mysqlconnector://{user}:{pas}@{host}:{3306}/{database}")

    username = 'admin'
    password = 'admin123'
    host = 'postgres'  # use service name, not localhost
    port = 5432
    database = 'mydb'

    try:
        engine = create_engine(f"postgresql+psycopg2://{username}:{password}@{host}:{port}/{database}")
        print("Database engine created successfully.")
    except Exception as e:
        print("Error creating engine:", e)

    read_store(engine)
    build_schema(engine)

if __name__ == "__main__":
    #sql script creation
    main()
