from pyspark.sql import SparkSession
from pyspark.sql.functions import col
spark = SparkSession.builder.appName('ML').getOrCreate()

airport_df = spark.read.csv('airports.csv', header=True, inferSchema=True)

flight_df = spark.read.csv('flights.csv', header=True, inferSchema=True)
delayed_df = flight_df.filter(flight_df['depdelay']>60)


departure_joined_df = delayed_df.join(
    airport_df,
    delayed_df["OriginAirportID"] == airport_df["airport_id"],
    'left'
).select(
    delayed_df['Carrier'],
    delayed_df['DestAirportID'],
    delayed_df['DepDelay'],
    delayed_df['ArrDelay'],
    airport_df['city'].alias("dep_city"),
    airport_df['name'].alias('dep_airport'),
    airport_df['state'].alias("dep_state"),
)


departure_joined_df = departure_joined_df.alias("dep")
airport_df2 = airport_df2.alias("arr")

arrival_joined_df = departure_joined_df.join(
    airport_df2,
    col("dep.destairportid") == col("arr.airport_id"),
    "left"
).select(
    col("dep.carrier"),
    col("dep.depdelay"),
    col("dep.arrdelay"),
    col("dep.dep_city"),
    col("dep.dep_airport"),
    col("dep.dep_state"),
    col("arr.city").alias("arr_city"),
    col("arr.name").alias("arr_airport"),
    col("arr.state").alias("arr_state")
)