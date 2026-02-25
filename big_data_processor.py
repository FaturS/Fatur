import pandas as pd
from pyspark.sql import SparkSession

# Initialize Spark session
spark = SparkSession.builder \
    .appName('Big Data Processor') \
    .getOrCreate()

class BigDataProcessor:
    def __init__(self, data_path):
        self.data_path = data_path

    def load_data(self):
        # Load data using Pandas
        self.df = pd.read_csv(self.data_path)
        return self.df

    def analyze_data(self):
        # Perform some analysis on the DataFrame
        # Example: Get summary statistics
        summary = self.df.describe()
        return summary

    def process_data_with_spark(self):
        # Load data into a Spark DataFrame
        spark_df = spark.read.csv(self.data_path, header=True, inferSchema=True)
        # Example transformation: filter data
        filtered_df = spark_df.filter(spark_df['column'] > 100)
        return filtered_df.collect()

if __name__ == '__main__':
    processor = BigDataProcessor('path/to/big_data.csv')
    print(processor.load_data())
    print(processor.analyze_data())
    print(processor.process_data_with_spark())