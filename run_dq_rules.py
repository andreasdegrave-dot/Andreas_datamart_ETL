import argparse #read argument from terminal
import re   #regex cek pola tex pakai regex untuk validasi data
import sys #untuk cek keluar error sys.exit(0) sukses/ sys.exit(1)
import types
import uuid #membuat id acak
import duckdb

from pathlib import Path

import yaml 
import run_sql
import dq_engine
def to_duckdb(sql):
    return re.sub(r"(\b\w+\b)\s*~\s*('(?:[^']|'')*')", r"regexp_matches(\1, \2)", sql)

class Cursor:
    def __init__(self, con): self.con = con
    def execute(self, q): self.res = self.con.execute(to_duckdb(q))
    def fetchone(self): return self.res.fetchall()[0]
    
TOKEN = "\x00AOS\x00"

def brace_safe(sql):
    return (sql.replace("{as_of_timestamp}", TOKEN).replace("{", "{{").replace("}", "}}")
               .replace(TOKEN, "{as_of_timestamp}"))

def main():
    ap =argparse.ArgumentParser()

    #masukkan ke variabel
    ap.add_argument("--data_dir", default="megamart_dataset") #ambil path folder megamart
    ap.add_argument("--rules", default="dq_rules.yaml") #ambil path folder ddq_rules
    ap.add_argument("--ddl", default="ddl_audit.sql") #ambil path folder ddl_audit.sql (buat bikin table nya)
    args=ap.parse_args() #args.data_dir,args.rules
    
    cfg=yaml.safe_load(Path(args.rules).read_text(encoding="utf-8"))  #baca yaml nya
    as_of = cfg["engine_config"]["as_of_timestamp"]  #karena sudah di read 
    
    # 
    ads = cfg["engine_ads"] ["data_andreas"]
    print("isi as_of:",as_of)
    print("isi andreas:",args.rules)
    
#=========CREATE BRONZE============================================================================================================================
    #CREATE BRONZE STYLE 1---------------
    con =run_sql.connect(args.data_dir) #call run_sql.py --INSERT BRONZE
    print("style bronze 1")
    # print("isi con",con)
    
    #END CREATE BRONZE STYLE 1------------
    
    #CREATE BRONZE STYLE 2---------------
    # con = duckdb.connect()
    # bronze_sql = Path("transform_bronze.sql").read_text(encoding="utf-8")
    # for stmt in con.extract_statements(bronze_sql):
    #     con.execute(stmt.query)    
    #print("style bronze 1")
    #END CREATE BRONZE STYLE 2---------------
    
    cur, run_id= Cursor(con),str(uuid.uuid4())
    print("===============create Bronze Done========================")
#========END CREATE BRONZE=========================================================================================================================
    
#=========CREATE GOVERNANCE========================================================================================================================

    results = []
    for rule in cfg["rules"]: #looping rules di dq_rules.yaml . cfg sudah di declare di baris 34 --> dimasukkan ke dalam rule
        rule= dict(rule, sql_logic=brace_safe(rule["sql_logic"]))
        results.append(dq_engine.evaluate_rule(cur, rule, as_of, run_id)) 
    
    con.execute("CREATE SCHEMA IF NOT EXISTS governance")
    ddl = Path(args.ddl).read_text(encoding="utf-8").replace("CREATE SCHEMA IF NOT EXISTS governance;", "")
    for stmt in con.extract_statements(ddl): #buat table
        con.execute(stmt.query)
    for r in results: #inserte ke table
        con.execute("INSERT INTO governance.dq_audit_results VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [r["run_id"], r["as_of_timestamp"], r["executed_at"].replace("+00:00", ""), r["rule_id"],
                     r["table_name"], r["column_name"], r["dimension"], r["severity"], r["total_rows"],
                     r["passed_rows"], r["failed_rows"], r["pass_rate"], r["threshold"], r["status"],
                     r["execution_ms"]])
    print("===============create Governance Done========================")
#=========END CREATE GOVERNANCE========================================================================================================================

#==========CREATE SILVER=======================================================================================================================================================================
    # Jalankan transformasi Bronze -> Silver 
    silver_sql = Path("transform_silver.sql").read_text(encoding="utf-8")
    for stmt in con.extract_statements(silver_sql):
        con.execute(stmt.query)
    #cat: disini dibuat governance juga
    print("===============create Silver Done========================")
#---------END CREATE SILVER===============================================================================================================================

#========CREATE GOLD====================================================================================================================================
    gold_sql = Path("transform_gold.sql").read_text(encoding="utf-8")
    for stmt in con.extract_statements(gold_sql):
        con.execute(stmt.query)
    print("===============create Gold  Done========================")
#========END CREATE GOLD====================================================================================================================================

#=======CREATE PARQUET======================================================================================================================================
    gold_dir = Path("gold_export")
    gold_dir.mkdir(exist_ok=True)#create folder gold_Export
    for tbl in ["fact_transactions", "mart_daily_sales", "mart_bank_reconciliation", "mart_inventory_health", "mart_dq_scorecard"]:
        con.execute(f"COPY gold.{tbl} TO '{(gold_dir / f'{tbl}.parquet').as_posix()}' (FORMAT PARQUET)")   
        #dibuat pacquetnya
    print("===============create Parquet Done========================")
#======END CREATE PARQUET==================================================================================================================================
    
#========CREATE UI DUCKDB====================================================================================================================================
    db_path = Path("megamart_warehouse.duckdb")
    if db_path.exists():
        db_path.unlink()
    con.execute(f"ATTACH '{db_path.as_posix()}' AS out_db")
    con.execute("COPY FROM DATABASE memory TO out_db")
    con.execute("DETACH out_db")
    return con, results
    print("===============create Duckdb Done========================")

    #callnya pake ini diterminal
    #python -c "import duckdb; con = duckdb.connect('megamart_warehouse.duckdb'); con.execute('CALL start_ui()'); input('Tekan Enter untuk menutup...')"
#========END CREATE UI DUCKDB====================================================================================================================================    
    

if __name__ =="__main__":
    main()
    
    