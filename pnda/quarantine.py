import pandas as pd

#pip install openpyxl


#baca transactions csv
df_trx = pd.read_csv("megamart_dataset/transactions.csv")
for col in["total_amount","discount_amount","tax_amount"]:
    df_trx[col]= pd.to_numeric(df_trx[col], errors="coerce")

#hitung pajak ppn    
pajak_fix=(df_trx["total_amount"] - df_trx["discount_amount"].fillna(0)) * 0.11 #logic pajak secara manual. fillna buat yang null keisi 0
df_trx["pajak_fix"]=  (pajak_fix).abs() 
df_trx["selisih_ppn"]= (df_trx["tax_amount"] - pajak_fix).abs() #cari selisih

print(df_trx[["txn_id","total_amount","discount_amount","tax_amount","pajak_fix","selisih_ppn","customer_id"]].head(10)) #print dan ditambahkan baris pajak_fix dan selisih_ppn

#separate valid -non valid
kondisi_valid =df_trx["selisih_ppn"].notna() & (df_trx["selisih_ppn"] <=1)
trx_silver=df_trx[kondisi_valid].copy()
trx_quarantine=df_trx[~kondisi_valid].copy()
trx_quarantine["reason"]="selisih ppn lebih besar dari 1 persen"

print("hasil pemeriksaan ")
print("+++++++++++++++++++++++")
print("total_awal           :",len(df_trx))
print("silver           :",len(trx_silver))
print("quarantine           :",len(trx_quarantine))

cust_query =df_trx["customer_id"] =="CUST0000135"
print("hasil trx per customer")
print("+++++++++++++++++++++++")
print(df_trx[cust_query] [["txn_id","total_amount","discount_amount","tax_amount","pajak_fix","selisih_ppn","customer_id"]]) 


print("=============================================")

#------------------------------------------------------------------
#report
#------------------------------------------------------------------

df_stores =pd.read_csv("megamart_dataset/stores.csv")
#JOIN antara trx_silver dan stores.csv (padanan SQL:  JOIN stores ON store_id)
trx_lengkap =(
                trx_silver.merge
                ( 
                df_stores[["store_id","store_name","city"]], #ambil 3 kolom
                on="store_id", #join di trx_silver.store_id = df_stores.store_id
                #how="left" #untuk left_join
                )
            .assign(
                    txn_timestamp=lambda d: pd.to_datetime(
                        d["txn_timestamp"], format="mixed", errors="coerce"
                    ).dt.tz_localize(None) #ini harus dilakukan karena excel akan error buat timezone
                ) #excel rubah ke date time
            .sort_values("txn_timestamp", ascending=True) #sort time
            )


rekap_toko=(
    trx_lengkap.groupby(["store_id","store_name","city"], as_index= False)
    .agg(
        jumlah_transaksi=("txn_id","count"),
        total_omzet =("total_amount","sum"),
        total_ppm=("tax_amount","sum")
    )
    .sort_values("total_omzet", ascending =False)
    
)


print("=========================RECAP STORE====================")
print(rekap_toko)
# print(trx_lengkap)
        
trx_magelang = trx_lengkap[trx_lengkap["city"] == "Magelang"]
print("=========================print excel====================")
output_excel = "pnda/laporan_megamart.xlsx"
with pd.ExcelWriter(output_excel, engine="openpyxl") as writer:
    rekap_toko.to_excel(writer, sheet_name="Rekap_Toko", index=False)
    trx_quarantine.to_excel(writer, sheet_name="Data_Quarantine", index=False)
    #trx_magelang.to_excel(writer,sheet_name ="Region Magelang", index =False)
    
    # loop otomatis bikin 1 sheet per kota (Region <NamaKota>)
    for nama_kota, data_kota in trx_lengkap.groupby("city"):
        nama_sheet = f"trx {nama_kota}"[:31]  # Batas maksimal nama sheet Excel adalah 31 karakter
        data_kota.to_excel(writer, sheet_name=nama_sheet, index=False)


print(f"\nSelesai! File Excel berhasil dibuat di: {output_excel}")