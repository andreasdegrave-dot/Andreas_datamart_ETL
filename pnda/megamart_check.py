import pandas as pd

#1 baca csv
df_cust = pd.read_csv("megamart_dataset/customers.csv",dtype={"nik": str,"phone":str}) #nik sama phone dijadikkan str
df_stores = pd.read_csv("megamart_dataset/stores.csv")

print( "jumlah baris & kolom",df_cust.shape) #df_cust.shape untuk ambil jumlah baris dan kolom
#print(df_cust.head(3)) #ambil topthree nya

# 2. Cek struktur & jumlah nilai kosong per kolom (padanan: COUNT(*) WHERE col IS NULL)
print(" cek  jumlah data kosong per kolom")
print("=============================================")
print(df_cust.isna().sum()) #isna untuk cek kolom yang nul. trus dijumlahkan 

#vcek data yang email nya null
check_email_null =df_cust[df_cust["email"].isna()][["customer_id","full_name","email","nik"]]
#print(check_email_null.to_string()) #full semua tp dilimit 60)
#print(check_email_null.head(3))

print("cek nik dan email valid")
print("=============================================")
nik_bersih = df_cust["nik"].fillna("").str.strip() #str.strip itu trim kiri dan kanan
email_bersih =df_cust["email"].fillna("").str.strip()

#cek regex
nik_valid=nik_bersih.str.match(r"^[0-9]{16}$")
email_valid =email_bersih.str.match(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")


print("cek nik dan email tidak valid")
print("=============================================")
cust_gagal =df_cust[~( nik_valid & email_valid)] #~ tanda ini yang not. jadi ambil yang ga valid. kalau mau cari yang valid  hilangin ~
print(cust_gagal[["customer_id","nik","email"]].head(100)) #keluarin kolom yang diminta trus cek berdasarkan variabel cust_gagal


print("=============================================")
cust_nik_gagal =df_cust[~(nik_valid)] #filter nik yang gagal berdasarkan nik_valid
cust_email_gagal =df_cust[~(email_valid)] #filter email yang gagal berdasarkan email_valid
print("jumlah nik gagal ==>",len(cust_nik_gagal)) 
print("jumlah email gagal-->",len(cust_email_gagal))
print("jumlah email dan nik gagal-->",len(cust_gagal)) #cust_gagal baris 32

cust_query_id=df_cust["customer_id"] =="CUST0000135" #variabel filter
cust_nik =df_cust["nik"] =="7452455574696607" #variabel filter
print("=============================================")
cust_query_email_valid = df_cust[cust_query_id & ~email_valid]   #contoh filter. cari yang customer id sesuai variabel dan email tidak valid
print(cust_query_email_valid[["customer_id","nik","full_name","email"]]) 
print("=============================================")

print(df_cust[~email_valid & cust_query_id & cust_nik] [["customer_id","nik","full_name","email"]]) 






