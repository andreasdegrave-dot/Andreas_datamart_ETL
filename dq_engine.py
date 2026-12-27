import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal , ROUND_HALF_UP
import yaml

def evaluate_rule(cursor, rule :dict, as_of_timestamp: str,run_id : str)-> dict:
    start_time = time.perf_counter() #start_time
    query = rule["sql_logic"].format(as_of_timestamp =as_of_timestamp)
    cursor.execute(query)
    total_rows,passed_rows = cursor.fetchone() #mengambil hasil query return  total_rows dan passed_rows
    
    total_rows = int(total_rows or 0) #hitung baris. di yaml
    passed_rows =int(passed_rows or 0) #hitung baris yang pass .di yaml
    failed_rows =max(total_rows - passed_rows,0) #hitung fail row . cari selisih
    
    if total_rows ==0:
        pass_rate = Decimal("0.00")
    else:
        raw_rate = (Decimal(passed_rows) / Decimal(total_rows)) * Decimal("100") #hitung rate/persentase
        pass_rate = raw_rate.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) #rate persentase cuman ada 2 angka decimal
    
    threshold = Decimal(str(rule["threshold"])) #ambil threshold nya/ rule berapa persen yang diperbolehkan
    status = "PASS" if (total_rows > 0 and pass_rate >= threshold) else "FAIL" #cek dia gagal apa tidak melihat threshold
    elapsed_ms = int((time.perf_counter() - start_time) * 1000) #cek waktu
    
    return {
    "run_id": run_id,
    "as_of_timestamp": as_of_timestamp,
    "executed_at": datetime.now(timezone.utc).isoformat(),
    "rule_id": rule["rule_id"],
    "table_name": rule["table"],
    "column_name": rule["column"],
    "dimension": rule["dimension"],
    "severity": rule["severity"],
    #ambil keterangan data di 26 rules di ymal di ambil hasil nya trus dimasukkan kesini contoh :rule["severity"]
    "total_rows": total_rows,
    "passed_rows": passed_rows,
    "failed_rows": failed_rows,
    "pass_rate": pass_rate,
    "threshold": threshold,
    
    "status": status,
    "execution_ms": elapsed_ms,
}

#main untuk cek 
def cek_yaml():
    from pathlib import Path
    import re
    import run_sql
    
    #buka dan ambil megamart
    con =run_sql.connect("megamart_dataset")
    cfg =yaml.safe_load(Path("dq_rules.yaml").read_text(encoding="utf-8"))
    as_of= cfg["engine_config"]["as_of_timestamp"]
    
    class Tescursor:
        def execute(self,q):
            q_duckdb =re.sub(r"(\b\w+\b)\s*~\s*('(?:[^']|'')*')", r"regexp_matches(\1, \2)", q)
            self.res = con.execute(q_duckdb)
        def fetchone(self):
            return self.res.fetchone()
    
    cur =Tescursor()
    run_id =str(uuid.uuid4())
    TOKEN="\x00AOS\x00"

    for rule in cfg["rules"]:
        sql_cek =(  
                rule["sql_logic"]
                .replace("{as_of_timestamp}",TOKEN)
                .replace("{", "{{")
                .replace("}", "}}")
                .replace(TOKEN, "{as_of_timestamp}")
        )
        cek_rule = dict(rule,sql_logic=sql_cek)
        hasil = evaluate_rule(cur,cek_rule,as_of,run_id)
        kolom = str(hasil["column_name"] or "-")
        print(
            f"{hasil['rule_id']:10s} | {hasil['table_name']:16s} | {kolom:18s} | "
            f"{hasil['total_rows']:7d} | {hasil['failed_rows']:6d} | {str(hasil['pass_rate']) + '%':>7s} | {hasil['status']}"
        )
        
def create_json():
    import json
    from pathlib import Path
    import re
    import run_sql

    con = run_sql.connect("megamart_dataset")
    cfg = yaml.safe_load(Path("dq_rules.yaml").read_text(encoding="utf-8"))
    as_of = cfg["engine_config"]["as_of_timestamp"]

    class Tescursor:
        def execute(self, q):
            q_duckdb = re.sub(r"(\b\w+\b)\s*~\s*('(?:[^']|'')*')", r"regexp_matches(\1, \2)", q)
            self.res = con.execute(q_duckdb)
        def fetchone(self):
            return self.res.fetchone()

    cur = Tescursor()
    run_id = str(uuid.uuid4())
    TOKEN = "\x00AOS\x00"
    semua_hasil = []  # <-- 1. Wadah penampung semua dictionary hasil

    for rule in cfg["rules"]:
        sql_cek = (
            rule["sql_logic"]
            .replace("{as_of_timestamp}", TOKEN)
            .replace("{", "{{")
            .replace("}", "}}")
            .replace(TOKEN, "{as_of_timestamp}")
        )
        rule_aman = dict(rule, sql_logic=sql_cek)
        hasil = evaluate_rule(cur, rule_aman, as_of, run_id)
        semua_hasil.append(hasil)  # <-- 2. Masukkan setiap hasil ke list

    # 3. Simpan ke file JSON dengan rapi (indent=2)
    Path("hasil_audit.json").write_text(
        json.dumps(semua_hasil, indent=2, default=str),
        encoding="utf-8"
    )
    print("Selesai! File hasil_audit.json berhasil dibuat.")
        
if __name__ == "__main__":
    create_json()
    print ("------------cek terminal---------------")
    cek_yaml()
