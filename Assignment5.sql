1. Create a transactional ORC table "ﬁre_data" with appropriate data types partitioned by city and buckted by call number into 4 buckets. Load data from staging table into this table.

filepath = '/home/sunbeam/Downloads/Fire_Department_Calls_for_Service (1) (1)/Fire_Department_Calls_for_Service.csv'
fire_schema = "
Call_Number String,
Unit_Id String,
Incident_Number String,
Call_type String,
Call_Date String,
Watch_date String,
recieved_dttm timestamp, 
entry_dttm timestamp,
dispatch_dttm timestamp,
response_dttm timestamp,
on_scene_dttm timestamp,
transport_dttm timestamp,
hospital_dttm timestamp,
call_final_disposition String,
available_dttm timestamp,
address string,
city string,
zipcode_of_incident integer,
battalion String,
station_area integer,
box integer,
original_priority String,
priority string,
final_priority integer,
als_unit boolean,
call_type_group String,
number_of_alarms integer,
unit_type String,
unit_sequence integer,
fire_prevention_district String,
supervisior_district String,
neighbourhoods String,
rowid String,
case_loc String,
data_as_of string,
data_loaded_At timestamp,
analysis_neighbourhoods integer
"

fire = spark.read\
		.option("header","false")\
		.option("nullvalue","NULL")\
		.schema(fire_schema)\
		.csv(filepath)

fire.printSchema()
fire.show()






2. Execute following queries on ﬁre dataset.
1. How many distinct types of calls were made to the ﬁre department?
2. What are distinct types of calls made to the ﬁre department?
3. Find out all responses for delayed times greater than 5 mins?
4. What were the most common call types?
5. What zip codes accounted for the most common calls?
6. What San Francisco neighborhoods are in the zip codes 94102 and 94103?
7. What was the sum of all calls, average, min, and max of the call response times?
8. How many distinct years of data are in the CSV ﬁle?
9. What week of the year in 2018 had the most ﬁre calls?
10. What neighborhoods in San Francisco had the worst response time in 2018?





Call Number	Unit ID	Incident Number	Call Type	Call Date	Watch Date	Received DtTm	Entry DtTm	Dispatch DtTm	Response DtTm	On Scene DtTm
80670268	82	8020924	Medical Incident	03/07/2008	03/07/2008	03/07/2008 04:05:37 PM	03/07/2008 04:06:05 PM	03/07/2008 04:06:59 PM		
80380388	B08	8012119	Alarms	02/07/2008	02/07/2008	02/07/2008 10:03:52 PM	02/07/2008 10:05:51 PM	02/07/2008 10:05:56 PM	02/07/2008 10:07:10 PM	
80140144	E33	8004586	Medical Incident	01/14/2008	01/14/2008	01/14/2008 11:16:19 AM	01/14/2008 11:17:02 AM	01/14/2008 11:17:28 AM	01/14/2008 11:17:42 AM	01/14/2008 11:23:16 AM








































