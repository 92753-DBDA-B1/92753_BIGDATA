4. Load Fire Service Calls with pre-deﬁned schema. Repeat all 10 Hive assignments on that dataset. Do the assignments using Dataframe syntax. Use Linux
# command below to create sample dataset.
file_path_fire = "/media/sunbeam/NewVolume/krishnankit/cdac/my_notes/big_data/data/Fire_Department_Calls_for_Service/Fire_Department_Calls_for_Service.csv"
schema = ""

fire_data = spark.read\
                .option("header", "true")\
                .schema(StructType([
                    StructField("callNumber", StringType()),
                    StructField("unitId", StringType()),
                    StructField("incidentNumber", LongType()),
                    StructField("callType", StringType()),
                    StructField("callDate", StringType()),
                    StructField("watchDate", StringType()),
                    StructField("received", StringType()),
                    StructField("entry", StringType()),
                    StructField("dispatch", StringType()),
                    StructField("response", StringType()),
                    StructField("onScene", StringType()),
                    StructField("transport", StringType()),
                    StructField("hospital", StringType()),
                    StructField("finalDisposition", StringType()),
                    StructField("address", StringType()),
                    StructField("availableTime", StringType()),
                    StructField("city", StringType()),
                    StructField("zipcode", LongType()),
                    StructField("battalion", StringType()),
                    StructField("stationArea", IntegerType()),
                    StructField("box", IntegerType()),
                    StructField("originalPriority", IntegerType()),
                    StructField("priority", StringType()),
                    StructField("finalPriority", StringType()),
                    StructField("alsUnit", BooleanType()),
                    StructField("callTypeGroup", StringType()),
                    StructField("numberOfAlarms", IntegerType()),
                    StructField("unitType", StringType()),
                    StructField("unitSequence", IntegerType()),
                    StructField("firepreventionDist", IntegerType()),
                    StructField("supervisorDist", IntegerType()),
                    StructField("neighborhoods", StringType()),
                    StructField("rowId", StringType()),
                    StructField("caseLocation", StringType()),
                    StructField("dataAsOf", StringType()),
                    StructField("dataLoadedAt", StringType()),
                    StructField("analysisNeighborhoods", StringType()),
                ]))\
                .csv(file_path_fire)


# fire_data.printSchema()
# fire_data.show()
fire_df = fire_data\
            .withColumn("callDate", to_date("callDate", "dd/mm/yyyy"))\
            .withColumn("watchDate", to_date("watchDate", "dd/mm/yyyy"))\
            .withColumn("received", to_timestamp("received", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("entry", to_timestamp("entry", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("dispatch", to_timestamp("dispatch", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("response", to_timestamp("response", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("onScene", to_timestamp("onScene", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("transport", to_timestamp("transport", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("hospital", to_timestamp("hospital", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("availableTime", to_timestamp("availableTime", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("dataAsOf", to_timestamp("dataAsOf", "dd/mm/yyyy hh:mm:ss a"))\
            .withColumn("dataLoadedAt", to_timestamp("dataLoadedAt", "dd/mm/yyyy hh:mm:ss a"))\

# fire_df.printSchema()

# 4.1. How many distinct types of calls were made to the ﬁre department?
# call_types_count = fire_data.select("callType").distinct().count()
# Output: Number of distinct types of calls:  33  

# print("Number of distinct types of calls: ", call_types_count)

# 4.2 What are distinct types of calls made to the ﬁre department?
call_types = fire_data.select("callType").distinct()

# call_types.show(truncate=False)

# Output:
# +--------------------------------------------+                                  
# |callType                                    |
# +--------------------------------------------+
# |Elevator / Escalator Rescue                 |
# |Marine Fire                                 |
# |Aircraft Emergency                          |
# |Confined Space / Structure Collapse         |
# |Structure Fire / Smoke in Building          |
# |Administrative                              |
# |Alarms                                      |
# |Odor (Strange / Unknown)                    |
# |Citizen Assist / Service Call               |
# |HazMat                                      |
# |Watercraft in Distress                      |
# |Explosion                                   |
# |Oil Spill                                   |
# |Vehicle Fire                                |
# |Suspicious Package                          |
# |Extrication / Entrapped (Machinery, Vehicle)|
# |Other                                       |
# |Outside Fire                                |
# |Traffic Collision                           |
# |Assist Police                               |
# +--------------------------------------------+
# only showing top 20 rows

# 4.3. Find out all responses for delayed times greater than 5 mins?
delayed_responses = fire_df.withColumn("delay", unix_timestamp("response") - unix_timestamp("received") / 300).filter("delay > 5")\
                        .select("unitId", "incidentNumber", "received", "response", "delay")


delayed_responses.show()

# Output:
# +------+--------------+-------------------+-------------------+--------------------+
# |unitId|incidentNumber|           received|           response|               delay|
# +------+--------------+-------------------+-------------------+--------------------+
# |   B08|       8012119|2008-01-02 22:03:52|2008-01-02 22:07:10|1.1952941912266667E9|
# |   E33|       8004586|2008-01-01 11:16:19|2008-01-01 11:17:42|1.1951692407366667E9|
# |    93|       8044077|2008-01-05 11:20:59|2008-01-05 11:23:17|1.1955140228033333E9|
# |   E44|       8015324|2008-01-02 18:16:14|2008-01-02 18:18:18|1.1952805047533333E9|
# |    86|       8011046|2008-01-02 12:22:23|2008-01-02 12:24:35|1.1952593525233333E9|
# |    82|       8027441|2008-01-03 14:29:41|2008-01-03 14:31:08|1.1953530320633333E9|
# |   M22|       7103158|2007-01-12 21:32:59|2007-01-12 21:35:07|1.1647225144033334E9|
# |   T02|       8042538|2008-01-05 13:09:47|2008-01-05 13:13:27|1.1955206110433333E9|
# |   E03|       8029452|2008-01-04 13:05:34|2008-01-04 13:07:55|1.1954341678866668E9|
# |   B01|       8000704|2008-01-01 18:09:26|2008-01-01 18:14:40|1.1951941761133332E9|
# |    72|       8002545|2008-01-01 16:17:40|2008-01-01 16:19:17|1.1951872754666667E9|
# |   T03|       8014470|2008-01-02 23:04:20|2008-01-02 23:09:20|1.1952979091333334E9|
# |   E13|       8028324|2008-01-04 19:44:02|2008-01-04 19:48:08|1.1954581011933334E9|
# |   M43|       8046485|2008-01-05 13:32:15|2008-01-05 13:45:48|     1.19552254755E9|
# |   T01|       8008096|2008-01-01 23:13:58|2008-01-01 23:16:22|1.1952122172066667E9|
# |   E38|       8041729|2008-01-05 14:17:53|2008-01-05 14:21:25|1.1955246754233334E9|
# |   E01|       8004766|2008-01-01 20:24:07|2008-01-01 20:26:54|1.1952020831766667E9|
# |   B03|       8025510|2008-01-03 00:03:43|2008-01-03 00:08:06|1.1953014232566667E9|
# |   M19|       8010239|2008-01-02 17:55:51|2008-01-02 17:59:36|     1.19527938683E9|
# |   B01|       8028611|2008-01-04 17:59:16|2008-01-04 18:01:05|1.1954516991466668E9|
# +------+--------------+-------------------+-------------------+--------------------+



# 4.4. What were the most common call types?
most_common_calls = fire_df\
                        .groupBy("callType")\
                        .count()\
                        .orderBy("count", ascending=False)\
                        .limit(10)

# most_common_calls.show()

# Output:
# +--------------------+-------+                                                  
# |            callType|  count|
# +--------------------+-------+
# |    Medical Incident|4247943|
# |              Alarms| 720968|
# |      Structure Fire| 714873|
# |   Traffic Collision| 259541|
# |               Other| 110855|
# |Citizen Assist / ...|  96222|
# |        Outside Fire|  85967|
# |        Water Rescue|  34061|
# |Gas Leak (Natural...|  30484|
# |        Vehicle Fire|  28378|
# +--------------------+-------+

# 4.5. What zip codes accounted for the most common calls?
wnd_callType = Window.partitionBy("callType") 
most_common_zipcodes = fire_df\
                        .withColumn("callCount", count("*").over(wnd_callType))\
                        .groupBy("callType", "callCount")\
                        .agg(
                            collect_set("zipcode")
                        )\
                        .orderBy("callCount")

# most_common_zipcodes.show(truncate=False)

#Output:
# +--------------------+---------+--------------------+                           
# |            callType|callCount|collect_set(zipcode)|
# +--------------------+---------+--------------------+
# |      Administrative|      345|[94132, 94124, 94...|
# |  Aircraft Emergency|     1512|[94132, 94121, 94...|
# |              Alarms|   720968|[94132, 94124, 94...|
# |Confined Space / ...|      791|[94132, 94124, 94...|
# |Elevator / Escala...|    17952|[94132, 94124, 94...|
# |Lightning Strike ...|       21|[94118, 94122, 94...|
# |         Marine Fire|      508|[94124, 94111, 94...|
# |Odor (Strange / U...|    13673|[94132, 94124, 94...|
# |Structure Fire / ...|    18894|[94132, 94124, 94...|
# |       Assist Police|     1508|[94132, 94124, 94...|
# |Citizen Assist / ...|    96222|[94132, 94124, 94...|
# |   Electrical Hazard|    21907|[94132, 94124, 94...|
# |           Explosion|     3067|[94132, 94124, 94...|
# |Extrication / Ent...|      935|[94132, 94124, 94...|
# |Gas Leak (Natural...|    30484|[94132, 94124, 94...|
# |              HazMat|     4399|[94132, 94124, 94...|
# |   High Angle Rescue|     1456|[94132, 94124, 94...|
# |           Oil Spill|      518|[94132, 94124, 94...|
# |               Other|   110855|[94132, 94124, 94...|
# |        Outside Fire|    85967|[94132, 94124, 94...|
# +--------------------+---------+--------------------+
# only showing top 20 rows


# 4.6. What San Francisco neighborhoods are in the zip codes 94102 and 94103
neighborhoods_in_San_Francisco = fire_df\
                                    .filter("zipcode IN (94102, 94103)")\
                                    .select("neighborhoods", "zipcode").distinct()

# neighborhoods_in_San_Francisco.show()

# 4.7. What was the sum of all calls, average, min, and max of the call response times?
reponse_aggregates = fire_df\
                        .where(expr("year(callDate) = 2018"))\
                        .withColumn("delay", unix_timestamp("response") - unix_timestamp("received"))\
                        .agg(
                            sum("delay").alias("total_delay"),
                            avg("delay").alias("avg_delay"),
                            min("delay").alias("min_delay"),
                            max("delay").alias("max_delay")
                        )

reponse_aggregates.show()

#Output:
# +-----------+-----------------+---------+---------+                             
# |total_delay|        avg_delay|min_delay|max_delay|
# +-----------+-----------------+---------+---------+
# |   39303453|129.8562224740558|   -86370| 30499374|
# +-----------+-----------------+---------+---------+

# 4.8. How many distinct years of data are in the CSV ﬁle?
distinct_years = fire_df\
                    .select(year("callDate").alias("Year")).distinct().count()

# distinct_years.show()

#Output:
# +----+                                                                          
# |Year|
# +----+
# |2003|
# |2007|
# |2018|
# |2015|
# |2023|
# |2006|
# |2022|
# |2013|
# |2014|
# |2019|
# |2004|
# |2020|
# |2012|
# |2009|
# |2016|
# |2001|
# |2005|
# |2000|
# |2010|
# |2011|
# +----+
# only showing top 20 rows


# 4.9. What week of the year in 2018 had the most ﬁre calls?
week_most_fire_calls_in_2018 = fire_df\
                                    .where(expr("year(callDate) = 2018"))\
                                    .groupBy(weekofyear("callDate").alias("week"))\
                                    .count()\
                                    .orderBy("count", ascending=False)

week_most_fire_calls_in_2018.show()

# Output:
# +----+------+                                                                   
# |week| count|
# +----+------+
# |   1|181900|
# |   2|128800|
# +----+------+


# 4.10. What neighborhoods in San Francisco had the worst response time in 2018?
worst_response_time = fire_df\
                        .where(expr("year(callDate) = 2018"))\
                        .withColumn("delay", unix_timestamp("response") - unix_timestamp("received"))\
                        .groupBy("neighborhoods")\
                        .agg(
                            avg("delay").alias("avgdelay")
                        )\
                        .orderBy("avgdelay", ascending=False)

worst_response_time.show()

#Output:
# +--------------------+------------------+                                       
# |       neighborhoods|          avgdelay|
# +--------------------+------------------+
# |     South of Market|1023.6706147593039|
# |           Glen Park|244.83666666666667|
# |            Seacliff|230.45904761904762|
# |        McLaren Park|214.68802228412255|
# |                None|204.07291666666666|
# |    Golden Gate Park|203.01874633860575|
# |   Lone Mountain/USF|187.34314550042052|
# |     Pacific Heights| 168.9421501421167|
# |           Japantown|167.83761939750184|
# |      Outer Richmond|148.65479219677692|
# |      Inner Richmond|140.13831680650904|
# |           Excelsior|129.30378502375882|
# |         North Beach| 128.3726159094433|
# |      Haight Ashbury|118.49293246578416|
# |           Lakeshore|115.51553767046725|
# |        Potrero Hill|114.58039505261215|
# |   Visitacion Valley|112.74188222344524|
# |    Western Addition| 84.15291076216009|
# |           Chinatown| 71.20536019119153|
# |Bayview Hunters P...| 58.16611078412138|
# +--------------------+------------------+
