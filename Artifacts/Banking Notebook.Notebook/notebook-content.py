# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "adbd7965-f64a-472b-b3a1-e237d932c26b",
# META       "default_lakehouse_name": "Banking_LH",
# META       "default_lakehouse_workspace_id": "36e39287-04a6-4e8f-a9c0-e56b9881d1da",
# META       "known_lakehouses": [
# META         {
# META           "id": "adbd7965-f64a-472b-b3a1-e237d932c26b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *
from pyspark.sql.types import *
import uuid
import re


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

run_id = str(uuid.uuid4())
display(run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
create table if not EXISTS control.watermark(
    table_name string,
    last_watermark TIMESTAMP,
    updated_at TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""

MERGE into control.watermark as t
USING (select 'accounts' as table_name, '1900-01-01 00:00:00' as last_watermark, CURRENT_TIMESTAMP() as updated_at
union all 
select 'branch', '1900-01-01 00:00:00', CURRENT_TIMESTAMP
union all 
select 'customer', '1900-01-01 00:00:00', CURRENT_TIMESTAMP
union all 
select 'transaction', '1900-01-01 00:00:00', CURRENT_TIMESTAMP 
) as s
on t.table_name = s.table_name
when not MATCHED THEN
INSERT (table_name, last_watermark, updated_at) values(
    s.table_name,
    s.last_watermark,
    s.updated_at
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
create table if not EXISTS control.audit_log(
    run_id string,
    table_name string,
    source_count BIGINT,
    valid_count BIGINT,
    status string,
    updated_at TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
create table if not EXISTS control.pipeline_log(
    run_id string,
    pipeline_name string,
    start_at TIMESTAMP,
    end_at TIMESTAMP,
    status string
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
create table if not EXISTS control.error_log(
    run_id string,
    table_name string,
    error_message string,
    error_type string,
    error_time TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
create table if not EXISTS control.dq_log(
    run_id string,
    table_name string,
    source_count BIGINT,
    valid_rows BIGINT,
    invalid_rows BIGINT,
    dq_score DECIMAL(12,2),
    invalid_score DECIMAL(12,2),
    updated_at TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
create table if not EXISTS control.notification(
    run_id string,
    table_name string, 
    notification_type string,
    notification_message string,
    notification_sent_date TIMESTAMP
)
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_accounts = spark.sql("select * from  Banking_LH.Bronze.accounts")
df_branch = spark.sql("select * from Banking_LH.Bronze.branches")
df_customer = spark.sql("select * from Banking_LH.Bronze.customers")
df_transaction = spark.sql("select * from Banking_LH.Bronze.transactions")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

th = [df_accounts,df_customer,df_branch,df_transaction]
for t in th:
    print(f"Table Name: == ")
    display(t)
    print("="*27)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

table_config = [
    {
        "table_name":"customer",
        "df":df_customer,
        "save":"Tables/silver/dim_customer",
        "inc_col":"Modifieddate"
    },
    {
        "table_name":"accounts",
        "df":df_accounts,
        "save":"Tables/silver/fact_accounts",
        "inc_col":"Modifieddate"
    },
    {
        "table_name":"branch",
        "df":df_branch,
        "save":"Tables/silver/dim_branch",
        "inc_col":"Modifieddate"
    },
    {
        "table_name":"transaction",
        "df":df_transaction,
        "save":"Tables/silver/fact_transaction",
        "inc_col":"Modifieddate"
    }
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dq_rules = {
    "accounts" : (col('Accountid').isNotNull() &
                    col('Customerid').isNotNull() &
                    col('Branchid').isNotNull()),
    "branch" : (col('Branchid').isNotNull()),
    "customer" : (col('Customerid').isNotNull() &
                    col('Email').isNotNull() ),
    "transaction" :(col('Txnid').isNotNull() &
                    col('Accountid').isNotNull() &
                        col('Amountinr').isNotNull() )
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(f"Pipe line Start....")
spark.sql(f"""
insert into control.pipeline_log values(
    '{run_id}',
    'Incremental',
    CURRENT_TIMESTAMP(),
    Null,
    'Running'

)
""")

print("Main Code Starting....!")
try:


    for table in table_config:
        table_name = table['table_name']
        df = table['df']
        save = table['save']
        inc_col = table['inc_col']

        print("=="*30)
        print(f"Processing Table Name: {table_name}")
        clean_df = df.toDF(*[re.sub(r'[^A-Za-z]','',col).title() for col in df.columns])
        print(f"Extracting watermark date for incremental load....!")
        wt = spark.sql(f"""
        select last_watermark from control.watermark where table_name = '{table_name}'
        """)

        if wt is not None:
            
            l_wt = wt.collect()[0][0]
            incremental_df = clean_df.filter(col(inc_col)>lit(l_wt))
            
            print(f"Incremental Data loaded...")
        else:
            print(f"Going to Full Load...")
            
            incremental_df = df
        source_count = incremental_df.count()
        if source_count >0:
            print(f"New Rows Found for Table Name : {table_name}")
        else:
            print("NO New Rows Found for Table Name: {table_name}")
            continue
        print(f"Incremental Data Processes Successfully...")
        # Data Standardization
        if table_name == 'customer':
            incremental_df = incremental_df.withColumn('Custname', coalesce(trim(regexp_replace(col('Custname'),r'[^A-Za-z ]','')),lit('Unknown')))\
                                    .withColumn('Dob', coalesce(to_date(col('Dob'),"yyyy-MM-dd"),
                                                            to_date(col('Dob'),'yyyy/MM/dd'),
                                                            to_date(col('Dob'),"yyyyMMdd"),
                                                            to_date(col('Dob'),"dd/MM/yyyy"),
                                                            to_date(col('Dob'),"MM/dd/yyyy"),
                                                            to_date(col('Dob'),"dd-MM-yyyy")))\
                                    .withColumn('Gender', when(lower(col('Gender')) == 'f','Female')
                                                            .when(lower(col('Gender'))=='m','Male').otherwise('Unknow'))\
                                    .withColumn('Email', lower(col('Email')))\
                                    .withColumn('City', trim(initcap(col('City'))))\
                                    .withColumn('Kycflag', coalesce(col('Kycflag'),lit('Unknow')))
        elif table_name == 'branch':
            incremental_df = incremental_df.withColumn('Branchname', coalesce(trim(initcap(col('Branchname'))),lit('Unknow')))\
                                            .withColumn('Region', coalesce(trim(initcap(lower(col('Region')))),lit('Unknow')))
        elif table_name == 'transaction':
            incremental_df = incremental_df.withColumn('Txndate', coalesce(to_date(col('Txndate'),"yyyy-MM-dd" ),
                                                        to_date(col('Txndate'),"yyyy-MMM-dd"),
                                                        to_date(col('Txndate'),"dd-MM-yyyy"),
                                                        to_date(col('Txndate'),"yyyyMMdd"),
                                                        to_date(col('Txndate'),"yyyy/MM/dd"),
                                                        to_date(col('Txndate'),"dd/MM/yyyy"),
                                                        to_date(col('Txndate'),"dd-MMM-yyyy")))\
                                            .withColumn('Txntype', coalesce(trim(initcap(lower(col('Txntype')))),lit("Unknow")))\
                                            .withColumn('Channel', coalesce(col('Channel'),lit("Unknown")))\
                                            .withColumn('Remarks', regexp_replace(col('Remarks'),'#',' '))
        elif table_name == 'accounts':
            incremental_df = incremental_df.withColumn('Accounttype', trim(initcap(lower(col('Accounttype')))))\
                                            .withColumn('Opendate', coalesce(to_date(col('Opendate'),"yyyy/MM/dd"),
                                                                        to_date(col('Opendate'),"yyyyMMdd"),
                                                                        to_date(col('Opendate'),"dd-MM-yyyy"),
                                                                        to_date(col('Opendate'),"dd-MMM-yyyy"),
                                                                        to_date(col('Opendate'),"MM/dd/yyyy")))\
                                            .withColumn('Status', coalesce(col('Status'),lit("Unknown")))
        print(f"Data Standardization Successfully Completed....")
        print(f"Data Quality Rules inititated....")
        dq_conditions = dq_rules.get(table_name)
        valid_rows = incremental_df.filter(dq_conditions)
        invalid_rows= incremental_df.filter(~dq_conditions)
        valid_count = valid_rows.count()
        invalid_count = invalid_rows.count()
        dq_score = float('{:.2f}'.format((valid_count/source_count)*100))
        invalid_score = float('{:.2f}'.format((invalid_count/source_count)*100))
        print(f"Valid Row Count : {valid_count}")
        print(f"Invalid Rows Count : {invalid_count}")
        print(f"Dq Score: {dq_score}")
        print(f"Invalid Score :{invalid_score}")
        print(f"Data Score Completed Successfully for Table Name:{table_name}")
        #Write the data frame Valid and invalid 
        quarantine_df = invalid_rows.withColumn('table_name', lit(table_name))\
                                    .withColumn('reason',lit('DQ_rules_Not_Met'))\
                                    .withColumn('invalid_rows', lit(invalid_count))\
                                    .withColumn('quarantine_date', lit(current_timestamp()))
        quarantine_df.write.format('delta').mode('append').option('mergeSchema','true').save('Tables/control/quarantine_df')
        print(f"Quarantine Table write Successfully....")
        spark.sql(f"""
        insert into control.notification values(
            '{run_id}',
            '{table_name}',
            'Warning',
            'Rows_sent_to_Quarantine',
            CURRENT_TIMESTAMP()

        )
        """)
        print(f"Rows sent to Quarantine table for Table Name :{table_name}")
        print(f"Valid Table initiated for Writing...")
        valid_rows.write.format('delta').mode('append').option('mergeSchema','true').save(save)

        print(f"Valid Table Completed Successfully... for Table Name: {table_name}")
        r_wt = incremental_df.agg(max(col(inc_col)))
        new_wt = r_wt.collect()[0][0]
        spark.sql(f"""
        update control.watermark
        set last_watermark = TIMESTAMP('{new_wt}')
        where table_name = '{table_name}'
        """)
        print(f"Watermark Table Updated Successfully...")
        print(f"Audit Table Initiated For Successfull Tables")
        spark.sql(f"""
        insert into control.audit_log values(
            '{run_id}',
            '{table_name}',
            {source_count},
            {valid_count},
            'Success',
            CURRENT_TIMESTAMP()
        )
        
        """)
        print(f"Audit Log Completed for Valid Table Table Name: {table_name}")
        print(f"Notification Table inititated....")
        spark.sql(f"""
        insert into control.notification values(
            '{run_id}',
            '{table_name}',
            'Info',
            'Table_Successfully_Completed',
            CURRENT_TIMESTAMP()

        )
        """)
        print(f"Notification Completed for Success to Table Name: {table_name}")

except Exception as e:
    print("=" * 28)
    print("Error Occurred..")

    import traceback
    traceback.print_exc()

    error_message = str(e).replace("'", "''").replace("\n", " ")
    error_type = type(e).__name__
    print(f"Error Message :{error_message}" )
    print(f"Error Type : {error_type}")

    print(f"Error Logs Initiated for Failure Tables")
    spark.sql(f"""
    insert into control.notification values(
        '{run_id}',
        '{table_name}',
        'Warning',
        'Error Occure',
        CURRENT_TIMESTAMP()
    )
    """)
    print(f"Error Notification Log Completed Successfully....")
    print(f"Error Audit Log Initiated...")

    spark.sql(f"""
    insert  into control.audit_log values (
        '{run_id}',
        '{table_name}',
        0,
        0,
        'Fail',
        CURRENT_TIMESTAMP()

    )
    """)
    print(f"Fail Audit Log Successfully Completed For Table Name: {table_name}")
    print(f"Error Table Inititated Successfully....")
    spark.sql(f"""
    insert into control.error_log values(

        '{run_id}',
        '{table_name}',
        '{error_message}',
        '{error_type}',
        CURRENT_TIMESTAMP()
    )
    """)
    print(f"Error Table Completed Successfully....")

print(f"Loop Ends...")
spark.sql(f"""
update control.pipeline_log 
set end_at = CURRENT_TIMESTAMP(),
    status = 'Success'

where run_id = '{run_id}'

""")


    
        







# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
