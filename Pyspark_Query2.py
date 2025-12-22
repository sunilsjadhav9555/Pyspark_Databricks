# Databricks notebook source
df = spark.read.format('csv')\
    .option('header',True)\
    .load('/Volumes/filestore/default/tables/BigMart_Sales.csv')

# COMMAND ----------

df.display()

# COMMAND ----------


from pyspark.sql.types import * 
from pyspark.sql.functions import *  
     
my_strct_schema = StructType([ StructField('Item_Identifier',StringType(),True), StructField('Item_Weight',StringType(),True), StructField('Item_Fat_Content',StringType(),True), StructField('Item_Visibility',StringType(),True), StructField('Item_MRP',StringType(),True), StructField('Outlet_Identifier',StringType(),True), StructField('Outlet_Establishment_Year',StringType(),True), StructField('Outlet_Size',StringType(),True), StructField('Outlet_Location_Type',StringType(),True), StructField('Outlet_Type',StringType(),True), StructField('Item_Outlet_Sales',StringType(),True)

])

df = spark.read.format('csv')\
.option('header',True)\
.load('/Volumes/filestore/default/tables/BigMart_Sales.csv')


df.printSchema()

# COMMAND ----------

df.groupBy('Item_Type').agg(sum('Item_MRP')).display()

# COMMAND ----------

df.groupBy('Item_Type').agg(avg('Item_MRP')).display()

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP').alias('Total_MRP')).display()

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP'),avg('Item_MRP')).display()

# COMMAND ----------

data = [('user1','book1'),
        ('user1','book2'),
        ('user2','book2'),
        ('user2','book4'),
        ('user3','book1')]

schema = 'user string, book string'
df_book = spark.createDataFrame(data,schema)
df_book.display()

# COMMAND ----------

df_book.groupBy('user').agg(collect_list('book')).display()

# COMMAND ----------

df.select('Item_Type','Outlet_Size','Item_MRP').display()

# COMMAND ----------

df.groupBy('Item_Type').pivot('Outlet_Size').agg(avg('Item_MRP')).display()

# COMMAND ----------

df = df.withColumn('veg_flag',when(col('Item_Type') == 'Meat', 'Non-Veg').otherwise('Veg'))

# COMMAND ----------

df.display()

# COMMAND ----------

df.withColumn('veg_exp_flag',when(((col('veg_flag') == 'Veg') & (col('Item_MRP').cast('double')<100)),'Veg_Inexpensive')\
    .when((col('veg_flag') == 'Veg') & (col('Item_MRP').cast('double')>100),'Veg_Expensive')\
        .otherwise('Non-Veg')).display()

# COMMAND ----------

dataj1 = [('1','gaur','d01'),
          ('2','kit','d02'),
          ('3','sam','d03'),
          ('4','tim','d03'),
          ('5','aman','d05'),
          ('6','nad','d06')] 

schemaj1 = 'emp_id STRING, emp_name STRING, dept_id STRING' 

df1 = spark.createDataFrame(dataj1,schemaj1)

dataj2 = [('d01','HR'),
          ('d02','Marketing'),
          ('d03','Accounts'),
          ('d04','IT'),
          ('d05','Finance')]

schemaj2 = 'dept_id STRING, department STRING'

df2 = spark.createDataFrame(dataj2,schemaj2)

# COMMAND ----------

df1.display()

# COMMAND ----------

df2.display()

# COMMAND ----------

df1.join(df2, df1['dept_id'] == df2['dept_id'],'inner').display()

# COMMAND ----------

df1.join(df2,df1['dept_id'] == df2['dept_id'],'left').display()

# COMMAND ----------

df1.join(df2,df1['dept_id'] ==df2['dept_id'],'right').display()

# COMMAND ----------

df1.join(df2,df1['dept_id'] == df2['dept_id'], 'anti').display()

# COMMAND ----------

df.display()

# COMMAND ----------

from pyspark.sql.window import Window

# COMMAND ----------

df.withColumn('rowCol',row_number().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

from pyspark.sql.functions import rank, dense_rank, col
from pyspark.sql.window import Window
df.withColumn('rank', rank().over(Window.orderBy(col('Item_Identifier').desc()))).withColumn('denseRank',dense_rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()


# COMMAND ----------

df.withColumn('dum', sum('Item_MRP').over(Window.orderBy('Item_Identifier').rowsBetween(Window.unboundedPreceding,Window.currentRow))).display()

# COMMAND ----------

df.withColumn('cumsum', sum('Item_MRP').over(Window.orderBy('Item_Type'))).display()

# COMMAND ----------

df.withColumn('cumsum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.currentRow))).display()

# COMMAND ----------

df.withColumn('totalsum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.unboundedFollowing))).display()

# COMMAND ----------

def my_func(x):
    return x*x

# COMMAND ----------

my_udf = udf(my_func)

# COMMAND ----------

from pyspark.sql.functions import udf, col
from pyspark.sql.types import DoubleType

def my_func(x):
    return float(x) * float(x)

my_udf = udf(my_func, DoubleType())

df = df.withColumn(
    'mynewcol',
    my_udf(col('Item_MRP'))
)
display(df)

# COMMAND ----------

df.write.format('csv').save('/Volumes/filestore/default/tables/data.csv')

# COMMAND ----------

df.write.format('csv').mode('append').save('/Volumes/filestore/default/tables/data.csv')

# COMMAND ----------

df.write.format('csv').mode('append').option('path','/Volumes/filestore/default/tables/data.csv').save()

# COMMAND ----------

df.write.format('csv').mode('overwrite').option('path','/Volumes/filestore/default/tables/data.csv').save()

# COMMAND ----------

df.write.format('csv').mode('error').option('path','/Volumes/filestore/default/tables/data.csv').save()

# COMMAND ----------

df.write.format('csv').mode('ignore').option('path','/Volumes/filestore/default/tables/data.csv').save()

# COMMAND ----------

df.write.format('parquet').mode('overwrite').option('path','/Volumes/filestore/default/tables/data.csv').save()

# COMMAND ----------

df.write.format('delta').mode('overwrite').saveAsTable('my_table')

# COMMAND ----------

df.display()

# COMMAND ----------

df.createTempView('my_view')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from my_view where Item_Fat_Content = 'LF'

# COMMAND ----------

df_sql = spark.sql("select * from my_view where Item_Fat_Content = 'LF'")

# COMMAND ----------

df_sql.display()

# COMMAND ----------

