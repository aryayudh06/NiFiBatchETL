import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, when
import os


def build_spark_session(app_name='nifi-spark-etl'):
    spark = SparkSession.builder \
        .appName(app_name) \
        .config('spark.sql.shuffle.partitions', '4') \
        .getOrCreate()
    return spark


def etl(spark, input_path, output_path, checkpoint_path=None):
    # Read CSVs (expects header)
    df = spark.read.option('header', 'true').option('inferSchema', 'true').csv(os.path.join(input_path, '*.csv'))

    # Simple transformations: clean and type-cast
    # Example schema: id (int), name (string), amount (double), category (string), ts (string)
    df2 = df.withColumn('amount', when(col('amount').isNull(), 0).otherwise(col('amount').cast('double')))
    df2 = df2.withColumn('ingested_at', current_timestamp())

    # Aggregation example: total amount per category
    agg = df2.groupBy('category').sum('amount').withColumnRenamed('sum(amount)', 'total_amount')

    # Write outputs
    out_dir = os.path.join(output_path, 'processed')
    agg.write.mode('overwrite').parquet(out_dir)

    # write a small success marker
    marker = os.path.join(output_path, '_SUCCESS_MARKER')
    with open(marker, 'w') as f:
        f.write('processed')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()

    spark = build_spark_session()
    etl(spark, args.input, args.output)
    spark.stop()