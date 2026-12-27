SELECT a.txn_id
 from   bronze.transactions a,

        bronze.customers b 
where a.customer_id = b.customer_id
and a.customer_id ='CUST0000001'
;


select *from bronze.customers where customer_id ='CUST0000001';



SELECT * ,abs(closing_stock - (opening_stock + received + transferred_in - sold - transferred_out - waste)) as selisih
      FROM bronze.inventory_daily
      where abs(closing_stock - (opening_stock + received + transferred_in - sold - transferred_out - waste)) >= 0.5
      order by store_id ASC;

SELECT count(*) as selisih_fail
      FROM bronze.inventory_daily
      where abs(closing_stock - (opening_stock + received + transferred_in - sold - transferred_out - waste)) >=0.5
      