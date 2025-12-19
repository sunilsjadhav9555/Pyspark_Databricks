# Databricks notebook source
df_json = spark.read.format('json').option('inferSchema',True)\
    .option('header', True)\
    .option('multiLine', False)\
    .load('/Volumes/filestore/default/tables/drivers.json')

# COMMAND ----------

df_json.display()

# COMMAND ----------

dbutils.fs.ls('/Volumes/filestore/default/tables')

# COMMAND ----------

df = spark.read.format('csv').option('inferSchema', True).option('header', True).load('/Volumes/filestore/default/tables/BigMart_Sales.csv')

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df = spark.read.format('csv')\
    .option('header',True)\
    .load('/Volumes/filestore/default/tables/BigMart_Sales.csv')

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.display()

# COMMAND ----------

df.select(col('Item_Identifier'),col('Item_Weight'),col('Item_Fat_Content')).display()

# COMMAND ----------

df.select(col('Item_Identifier').alias('Item_Id')).display()

# COMMAND ----------

df.filter(col('Item_Fat_Content') == 'Regular').display()

# COMMAND ----------

df.filter((col('Item_Type') == 'Soft Drinks') & (col('Item_Weight').cast('float')<10)).display()

# COMMAND ----------

df.filter((col('Outlet_Size').isNull()) & (col('Outlet_Location_Type').isin('Tier 1','Tier 2'))).display()

# COMMAND ----------

df.withColumnRenamed('Item_Weight','Item_Wt').display()

# COMMAND ----------

df = df.withColumn('flag',lit("new"))

# COMMAND ----------

df.display()

# COMMAND ----------

df.withColumn('multiply', col('Item_Weight').cast('float')*col('Item_MRP').cast('float')).display()

# COMMAND ----------


from pyspark.sql.types import * 
from pyspark.sql.functions import *  
     
my_strct_schema = StructType([ StructField('Item_Identifier',StringType(),True), StructField('Item_Weight',StringType(),True), StructField('Item_Fat_Content',StringType(),True), StructField('Item_Visibility',StringType(),True), StructField('Item_MRP',StringType(),True), StructField('Outlet_Identifier',StringType(),True), StructField('Outlet_Establishment_Year',StringType(),True), StructField('Outlet_Size',StringType(),True), StructField('Outlet_Location_Type',StringType(),True), StructField('Outlet_Type',StringType(),True), StructField('Item_Outlet_Sales',StringType(),True)

])

df = spark.read.format('csv')\
.schema(my_strct_schema)\
.option('header',True)\
.load('/Volumes/filestore/default/tables/BigMart_Sales.csv')

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'), "Regular","Reg"))\
.withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'),"Low Fat" ,"LF"))
df.display()


# COMMAND ----------

df = df.withColumn('Item_Weight',col('Item_Weight').cast(StringType()))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.sort(col('Item_Weight').desc()).display()

# COMMAND ----------

df.sort(col('Item_Visibility').asc()).display()

# COMMAND ----------

df.sort(['Item_Weight','Item_Visibility'],ascending = [0,0]).display()

# COMMAND ----------

df.sort(['Item_Weight','Item_Visibility'], ascending = [0,1]).display()

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

df.drop('Item_Visibility').display()

# COMMAND ----------

df.drop('Item_Visibility','Item_Type').display()

# COMMAND ----------

df.dropDuplicates().display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

data1 = [('1','kad'),
         ('2','sid')]
schema1 = 'id STRING, name STRING'

df1 = spark.createDataFrame(data1,schema1)

data2 = [('3','rahul'),
         ('4','jas')]
schema2 = 'id STRING, name STRING'

df2 = spark.createDataFrame(data2,schema2)


# COMMAND ----------

df1.display()

# COMMAND ----------

df2.display()

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

df1.unionByName(df2).display()

# COMMAND ----------

df.select(upper('Item_Type').alias('upper_Item_Type'))

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn('curr_date',current_date())

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn('week_after',date_add('curr_date',7))
df.display()

# COMMAND ----------

df.withColumn('week_before',date_sub('curr_date',7)).display()

# COMMAND ----------

df = df.withColumn('week_before',date_add('curr_date',-7))
df.display()

# COMMAND ----------

df = df.withColumn('datediff',datediff('week_after','curr_date'))
df.display()

# COMMAND ----------

df= df.withColumn('week_before',date_format('week_before','dd-MM-yyyy'))
df.display()

# COMMAND ----------

df.dropna('all').display()

# COMMAND ----------

df.dropna('any').display()

# COMMAND ----------

df.dropna(subset = ['Outlet_Size']).display()

# COMMAND ----------

df.display()


# COMMAND ----------

df.fillna('NotAvailable').display()

# COMMAND ----------

df.fillna('NotAvailable', subset=['Outlet_Size']).display()

# COMMAND ----------

df.withColumn('Outlet_Type', split('Outlet_Type', ' ')).display()

# COMMAND ----------

df.withColumn('Outlet_Type', split('Outlet_Type', ' ')[1]).display()

# COMMAND ----------

df_exp = df.withColumn('Outlet_Type' ,split('Outlet_Type', ' '))
df_exp.display()

# COMMAND ----------

df_exp.withColumn('Outlet_Type', explode('Outlet_Type')).display()
df_exp.display()

# COMMAND ----------

df_exp.withColumn('Type1_flag', array_contains('Outlet_Type','Type1')).display()

# COMMAND ----------

df.display()

# COMMAND ----------

df.groupBy('Item_Type').agg(sum('Item_MRP')).display()

# COMMAND ----------

