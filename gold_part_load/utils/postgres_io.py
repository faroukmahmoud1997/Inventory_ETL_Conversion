from typing import Optional
from pyspark.sql import DataFrame


def get_schema_name(
        schema_name: Optional[str] = None, run_id: Optional[str] = None
) -> str:
    return schema_name or ("run_" + run_id if run_id else None) or "public"


def _get_postgres_connection_params() -> dict:
    postgres_host = "192.168.7.35"
    postgres_port = "5432"
    postgres_db = "AWS_Inventory"
    postgres_user = "swdev"
    postgres_password = "swdev"

    required_params = {
        "DB_HOST": postgres_host,
        "DB_DBNAME": postgres_db,
        "DB_USER": postgres_user,
    }

    missing_params = [param for param, value in required_params.items() if not value]
    if missing_params:
        raise ValueError(f"Missing required PostgreSQL parameters: {missing_params}")

    return {
        "host": postgres_host,
        "port": postgres_port,
        "db": postgres_db,
        "user": postgres_user,
        "password": postgres_password,
        "url": f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}",
        "properties": {
            "user": postgres_user,
            "password": postgres_password,
            "driver": "org.postgresql.Driver",
        },
    }


def write_to_postgres(
        df: DataFrame,
        table_name: str,
        schema_name: str,
        mode: str = "overwrite",
        batch_size: int = 100000,
        num_partitions: int = 20,
) -> None:
    print("INFO: Writing data to PostgreSQL with optimized batching")

    pg_params = _get_postgres_connection_params()
    full_table_name = f"{schema_name}.{table_name}"

    record_count = len(df)
    print("INFO: PostgreSQL URL:", pg_params["url"])
    print("INFO: Target table:", full_table_name)
    print("INFO: Records to write:", record_count)
    print("INFO: Write mode:", mode)
    print("INFO: Batch size:", batch_size)
    print("INFO: Number of partitions:", num_partitions)

    if record_count > 100_000:
        print(f"INFO: Large dataset detected ({record_count} records), using true transactional chunking")
        write_to_postgres_true_chunks(df, table_name, schema_name, mode, batch_size)
    else:
        print("INFO: Using standard JDBC write for smaller dataset")
        optimized_properties = {
            **pg_params["properties"],
            "rewriteBatchedStatements": "true",
            "batchsize": str(batch_size),
            "fetchsize": "50000",
        }

        df.coalesce(num_partitions).write.jdbc(
            url=pg_params["url"],
            table=full_table_name,
            mode=mode,
            properties=optimized_properties,
        )


    print("INFO: Successfully wrote data to PostgreSQL")


def write_to_postgres_chunked(
        df: DataFrame,
        table_name: str,
        schema_name: str,
        mode: str = "overwrite",
        batch_size: int = 100000,
        num_partitions: int = 20,
) -> None:
    print("INFO: Starting optimized PostgreSQL loading for large dataset")

    pg_params = _get_postgres_connection_params()
    full_table_name = f"{schema_name}.{table_name}"

    record_count = df.count()
    print("INFO: Total records to load:", record_count)

    optimal_partitions = max(1, record_count // batch_size)
    actual_partitions = min(optimal_partitions, num_partitions)
    print("INFO: Using", actual_partitions, "partitions for loading")

    df_repartitioned = df.repartition(actual_partitions)
    partition_batch_size = min(batch_size // actual_partitions, 10000)

    optimized_properties = {
        **pg_params["properties"],
        "rewriteBatchedStatements": "true",
        "batchsize": str(partition_batch_size),
        "fetchsize": "10000",
        "numPartitions": str(actual_partitions),
        "isolationLevel": "READ_UNCOMMITTED",
    }

    print("INFO: Starting parallel JDBC write with optimized properties")
    print("INFO: Batch size per partition:", optimized_properties["batchsize"])

    df_repartitioned.write.jdbc(
        url=pg_params["url"],
        table=full_table_name,
        mode=mode,
        properties=optimized_properties,
    )

    print("INFO: Completed optimized PostgreSQL loading")


def write_to_postgres_manual_chunks(
        df: DataFrame,
        table_name: str,
        schema_name: str,
        mode: str = "overwrite",
        chunk_size: int = 50000,
) -> None:
    print("INFO: Starting manual chunked loading for maximum reliability")

    pg_params = _get_postgres_connection_params()
    full_table_name = f"{schema_name}.{table_name}"

    record_count = df.count()
    total_chunks = (record_count // chunk_size) + 1
    print(f"INFO: Processing {record_count} records in {total_chunks} chunks of {chunk_size} each")

    df_cached = df.cache()

    for i in range(total_chunks):
        start_offset = i * chunk_size
        chunk_df = df_cached.limit(chunk_size).offset(start_offset)
        chunk_count = chunk_df.count()
        if chunk_count == 0:
            print(f"INFO: No more data, stopping at chunk {i}")
            break

        print(f"INFO: Processing chunk {i + 1}/{total_chunks}: {chunk_count} records")

        simple_properties = {
            **pg_params["properties"],
            "batchsize": "5000",
        }

        chunk_mode = mode if i == 0 else "append"

        try:
            chunk_df.write.jdbc(
                url=pg_params["url"],
                table=full_table_name,
                mode=chunk_mode,
                properties=simple_properties,
            )
            print(f"INFO: Successfully wrote chunk {i + 1}")
        except Exception as e:
            print(f"ERROR: Failed to write chunk {i + 1}: {str(e)}")
            raise

    df_cached.unpersist()
    print("INFO: Completed manual chunked loading")


def write_to_postgres_true_chunks(
        df: DataFrame,
        table_name: str,
        schema_name: str,
        mode: str = "overwrite",
        chunk_size: int = 50000,
) -> None:
    print("INFO: Starting partitioned chunking for maximum reliability")

    pg_params = _get_postgres_connection_params()
    full_table_name = f"{schema_name}.{table_name}"

    record_count = df.count()
    optimal_partitions = max(1, record_count // chunk_size)
    actual_partitions = min(optimal_partitions, 50)

    print(f"INFO: Processing {record_count} records using {actual_partitions} partitions (~{record_count // actual_partitions} records per partition)")

    if mode == "overwrite":
        print("INFO: Creating/truncating table in overwrite mode")
        create_table_if_needed(df, full_table_name, pg_params)

    df_repartitioned = df.repartition(actual_partitions)
    columns = df.columns
    column_names = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))

    def write_partition(partition_iter):
        import psycopg2
        from psycopg2.extras import execute_batch

        partition_data = list(partition_iter)
        if not partition_data:
            return

        partition_size = len(partition_data)
        print(f"INFO: Processing partition with {partition_size} records")

        conn = psycopg2.connect(
            host=pg_params["host"],
            port=pg_params["port"],
            database=pg_params["db"],
            user=pg_params["user"],
            password=pg_params["password"]
        )

        try:
            sub_chunk_size = 10000
            for i in range(0, partition_size, sub_chunk_size):
                sub_chunk = partition_data[i:i + sub_chunk_size]
                chunk_tuples = [tuple(row) for row in sub_chunk]
                with conn.cursor() as cursor:
                    insert_sql = f"INSERT INTO {full_table_name} ({column_names}) VALUES ({placeholders})"
                    try:
                        execute_batch(cursor, insert_sql, chunk_tuples, page_size=1000)
                        conn.commit()
                        print(f"INFO: Successfully inserted {len(sub_chunk)} records")
                    except Exception as e:
                        conn.rollback()
                        print(f"ERROR: Failed to insert sub-chunk: {str(e)}")
                        raise
        finally:
            conn.close()

    print("INFO: Starting parallel partition processing...")
    df_repartitioned.foreachPartition(write_partition)
    print("INFO: Completed partitioned chunked loading")


def create_table_if_needed(df, table_name, pg_params):
    import psycopg2

    type_mapping = {
        'string': 'TEXT',
        'integer': 'INTEGER',
        'bigint': 'BIGINT',
        'double': 'DOUBLE PRECISION',
        'decimal': 'DECIMAL',
        'timestamp': 'TIMESTAMP',
        'date': 'DATE',
        'boolean': 'BOOLEAN'
    }

    conn = psycopg2.connect(
        host=pg_params["host"],
        port=pg_params["port"],
        database=pg_params["db"],
        user=pg_params["user"],
        password=pg_params["password"]
    )

    try:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
            column_defs = []
            for field in df.schema.fields:
                field_name = field.name
                spark_type = str(field.dataType).lower()
                pg_type = 'TEXT'
                for spark_t, pg_t in type_mapping.items():
                    if spark_t in spark_type:
                        pg_type = pg_t
                        break
                column_defs.append(f"{field_name} {pg_type}")
            create_sql = f"CREATE TABLE {table_name} ({', '.join(column_defs)})"
            cursor.execute(create_sql)
            conn.commit()
    finally:
        conn.close()


def write_to_postgres_via_s3(
        df: DataFrame,
        table_name: str,
        schema_name: str,
        s3_temp_path: str,
        mode: str = "overwrite",
        spark=None,
) -> None:
    print("INFO: === S3 COPY Strategy for Large Dataset ===")

    full_table_name = f"{schema_name}.{table_name}"
    pg_params = _get_postgres_connection_params()

    record_count = df.count()
    print(f"INFO: Processing {record_count} records for table {full_table_name}")

    temp_s3_path = f"{s3_temp_path.rstrip('/')}/{table_name}/"
    print(f"INFO: Step 1: Exporting to S3: {temp_s3_path}")

    try:
        df.coalesce(5).write.mode("overwrite") \
            .option("header", "false") \
            .option("compression", "gzip") \
            .csv(temp_s3_path)

        print("INFO: ✓ S3 export completed successfully")

        if mode == "overwrite":
            print("INFO: Step 2: Creating/truncating table schema")
            create_table_if_needed(df, full_table_name, pg_params)
            truncate_sql = f"TRUNCATE TABLE {full_table_name};"
            execute_commands(spark, [truncate_sql])
            print("INFO: ✓ Table prepared for COPY")

        print("INFO: Step 3: Using Spark JDBC write for faster bulk load")
        pg_params = _get_postgres_connection_params()

        df.write \
            .format("jdbc") \
            .option("url", pg_params["url"]) \
            .option("dbtable", full_table_name) \
            .option("user", pg_params["properties"]["user"]) \
            .option("password", pg_params["properties"]["password"]) \
            .option("driver", "org.postgresql.Driver") \
            .option("batchsize", "1000") \
            .option("numPartitions", "20") \
            .mode("overwrite") \
            .save()

        print("INFO: ✓ Spark JDBC write completed successfully")
        print("INFO: === S3 COPY Strategy Completed Successfully ===")
        print("INFO: Expected records:", record_count)

    except Exception as e:
        print(f"ERROR: S3 COPY strategy failed: {str(e)}")
        print("INFO: Falling back to chunked loading strategy...")
        write_to_postgres_true_chunks(
            df=df,
            table_name=table_name,
            schema_name=schema_name,
            mode=mode,
            chunk_size=5000
        )
        print("INFO: ✓ Fallback strategy completed")


def execute_commands(spark, commands: list[str]):
    print("INFO: Executing commands on PostgreSQL")

    pg_params = _get_postgres_connection_params()
    print("INFO: PostgreSQL URL:", pg_params["url"])
    print("INFO: Executing", len(commands), "commands")
    print("INFO: Password:", pg_params["password"])
    print("INFO: User:", pg_params["user"])
    print("INFO: everything:", pg_params)

    java_conn = spark._jvm.java.sql.DriverManager.getConnection(
        pg_params["url"], pg_params["user"], str(pg_params["password"])
    )

    stmt = java_conn.createStatement()
    try:
        for i, command in enumerate(commands, 1):
            snippet = command[:100] + "..." if len(command) > 100 else command
            print(f"INFO: Executing command {i}: {snippet}")
            stmt.execute(command)
        print("INFO: Successfully executed all commands")
    except Exception as error:
        print(f"ERROR: Error executing commands: {str(error)}")
        raise
    finally:
        stmt.close()
        java_conn.close()
