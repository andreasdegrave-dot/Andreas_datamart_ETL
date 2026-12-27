import argparse
from pathlib import Path as path_dir
import duckdb #buat duckdb


# +++++++++++++++++++++++++++++++++++++++++++++++++++++
# DIBUAT UNTUK EXCEL KE TABLE DUCKDB. CREATE DAN INSERT
# +++++++++++++++++++++++++++++++++++++++++++++++++++++

CASTS ={
            "transactions": {
                #FORMAT DATA CSV DICONVERT
                "txn_timestamp": "TIMESTAMP", 
                "txn_date": "DATE", 
                "total_amount": "DECIMAL(18,2)", 
                "gross_revenue": "DECIMAL(18,2)",
                "discount_amount": "DECIMAL(18,2)", 
                "net_revenue": "DECIMAL(18,2)",
                "cogs": "DECIMAL(18,2)", 
                "gross_profit": "DECIMAL(18,2)",
                "tax_amount": "DECIMAL(18,2)", 
                "basket_size": "BIGINT", 
            },
            "customers": {
                "registration_date": "DATE", 
                "lifetime_value": "DECIMAL(18,2)   ",
                "consent_marketing": "BOOLEAN", 
                "consent_analytics": "BOOLEAN",
                "consent_third_party": "BOOLEAN", 
                "churn_risk_score": "DECIMAL(5,2)",
                "first_purchase_date": "DATE", 
                "last_purchase_date": "DATE",
            },
            "inventory_daily": {
                "snapshot_date": "DATE", "opening_stock": "BIGINT", "received": "BIGINT",
                "sold": "BIGINT", "transferred_in": "BIGINT", "transferred_out": "BIGINT",
                "waste": "DECIMAL(10,3)", "closing_stock": "DECIMAL(10,3)",
            },
            "stores": {
                "opening_date": "DATE", "store_size_sqm": "BIGINT",
                "monthly_rent": "DECIMAL(18,2)",
            },
            "bank_settlements": {
                "settlement_date": "DATE", "settlement_amount": "DECIMAL(18,2)",
                "transaction_count": "BIGINT",
            },
           
     }


def connect(data_dir): #data_dir adalah parameter folder
    con= duckdb.connect()
    con.execute("CREATE SCHEMA BRONZE")
    
    for table_cast, casts in CASTS.items(): #yang dilooping csv yang ada di cast saja
        replace = ", ".join(f"CAST({c} AS {t}) AS {c}" for c, t in casts.items())
        path = (path_dir(data_dir) / f"{table_cast}.csv").as_posix() 
        con.execute(
            f"CREATE VIEW bronze.{table_cast} AS SELECT * REPLACE ({replace}) "
            f"FROM read_csv('{path}', all_varchar=true, nullstr='')"
        )
        
    return con


def main():
   ap = argparse.ArgumentParser()
   ap.add_argument("sql_filee")
   ap.add_argument("--data_dir",default="megamart_dataset") 
   args =ap.parse_args()
   
   
   con =connect(args.data_dir)
   #con =connect("dq_rules.yaml")
   sql =path_dir(args.sql_filee).read_text(encoding="utf-8") #bikin sql nya trus call python run_sql.py tes_bronze.sql
   for i,loop_ads in enumerate(con.extract_statements(sql)):
       result = con.sql(loop_ads.query)
       if result is not None and loop_ads.type == duckdb.StatementType.SELECT:
           print(f"---hasil {i} ---")
           result.show()
   
def main_cek_data():
    cek_koneksi= connect("megamart_dataset")
    cek_koneksi.sql("select * from bronze.transactions where txn_id ='TXN0000000001' ").show()        

if __name__ =="__main__":
    main()
    
