from pyspark.sql.functions import row_number
# pip install mysql-connector-python==9.5.0
import mysql.connector
import os
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col

os.environ['PYSPARK_PYTHON'] = 'C:/Users/Rohit/AppData/Local/Programs/Python/Python310/python.exe'
os.environ['PYSPARK_DRIVER_PYTHON'] = 'C:/Users/Rohit/AppData/Local/Programs/Python/Python310/python.exe'

print("----------------------Pre - env - setup--------------------------")


# 📒 get the new records from the source table using left anti-join
def get_new_records(source_df,destination_df):
    new_records = source_df.join(destination_df, on="id", how="left_anti")
    print("📌 New Records")
    new_records.show()

    new_records.write \
        .format("jdbc") \
        .option("url", "jdbc:mysql://localhost:3306/da_product_orders") \
        .option("user", "root") \
        .option("password", "your_password") \
        .option("dbtable", "da_orders") \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .mode("append") \
        .save()

def upsert_data(source_df,destination_df):
    combined_df = destination_df.union(source_df).dropDuplicates(["id", "order_date"])
    window_spec = Window.partitionBy("id").orderBy(col("order_date").desc())
    ranked_df = combined_df.withColumn("row_num", row_number().over(window_spec))

    print("📌 Ranked DataFrame:")
    ranked_df.show()

    duplicate_rows = ranked_df.filter("row_num > 1").drop("row_num")
    latest_records = ranked_df.filter("row_num = 1").drop("row_num")

    ids_to_delete = duplicate_rows.select("id").distinct().rdd.flatMap(lambda x: x).collect()
    print("🧹 IDs to delete from destination:", ids_to_delete)

    if ids_to_delete:
        conn = mysql.connector.connect(
            host="localhost",
            user="root",
            password="your_password",
            database="da_product_orders"
        )
        cursor = conn.cursor()
        id_list = ",".join(str(i) for i in ids_to_delete)
        delete_query = f"DELETE FROM da_orders WHERE id IN ({id_list})"
        cursor.execute(delete_query)
        conn.commit()
        cursor.close()
        conn.close()

        # Insert updated records
        updated_data = source_df.filter(col("id").isin(ids_to_delete))
        print("📥 Re-inserting updated records:")
        updated_data.show()

        updated_data.write \
            .format("jdbc") \
            .option("url", "jdbc:mysql://localhost:3306/da_product_orders") \
            .option("user", "root") \
            .option("password", "your_password") \
            .option("dbtable", "da_orders") \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .mode("append") \
            .save()

def delete_removed_records(source_df, destination_df):

    deleted_records = destination_df.join(
        source_df,
        on="id",
        how="left_anti"
    )

    print("🗑 Records deleted from source:")
    deleted_records.show()

    ids_to_delete = deleted_records.select("id") \
        .rdd.flatMap(lambda x: x).collect()

    print("IDs to delete:", ids_to_delete)

    if ids_to_delete:

        conn = mysql.connector.connect(
            host="localhost",
            user="root",
            password="your_password",
            database="da_product_orders"
        )

        cursor = conn.cursor()

        id_list = ",".join(str(i) for i in ids_to_delete)

        delete_query = f"""
        DELETE FROM da_orders
        WHERE id IN ({id_list})
        """

        cursor.execute(delete_query)

        conn.commit()

        cursor.close()
        conn.close()

        print("✅ Deleted records from destination")

def main():
    spark = SparkSession.builder \
        .appName("MySQL Incremental Load") \
        .master("local[*]").config("spark.jars",
                                   r"C:\Users\Rohit\PycharmProjects\PythonProject\Batch30\jar\mysql-connector-java-8.0.13.jar") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
    # Read source table
    print("Source Table")
    source_df = spark.read.format("jdbc") \
        .option("url", "jdbc:mysql://localhost:3306/product_orders") \
        .option("user", "root") \
        .option("password", "your_password") \
        .option("dbtable", "orders") \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .load()

    source_df.show()

    # Read destination table
    print("Destination table")
    destination_df = spark.read.format("jdbc") \
        .option("url", "jdbc:mysql://localhost:3306/da_product_orders") \
        .option("user", "root") \
        .option("password", "your_password") \
        .option("dbtable", "da_orders") \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .load()

    destination_df.show()

    #🚀 - read new records
    get_new_records(source_df,destination_df)
    # 🚀 - update records
    upsert_data(source_df,destination_df)
    # 🚀 - Delete records
    delete_removed_records(source_df,destination_df)

if __name__ == "__main__":
    main()

