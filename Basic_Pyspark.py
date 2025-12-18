# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

person_list = [
    ("Berry","","Allen",1,"M"),
    ("Oliver", "Queen", "", 2, "M"),
    ("Robert", "", "Williams", 3, "M"),
    ("Tony", "", "Stark", 4, "F"),
    ("Rajiv", "Mary", "Kumar", 5, "F")

]

person_schema = StructType([
    StructField("firstname", StringType(), True),
    StructField("middlename", StringType(), True),
    StructField("lastname", StringType(), True),
    StructField("id", IntegerType(), True),
    StructField("gender", StringType(), True)
])

person_df = spark.createDataFrame(person_list, schema=person_schema)
display(person_df)
person_df.printSchema()

# COMMAND ----------

deptdf = spark.read.option("header",True).csv("/Volumes/workspace/dept/department/departments.csv")
display(deptdf)
deptdf.printSchema()



# COMMAND ----------

deptdf2 = spark.read.option("header",True).option("inferSchema",True).csv("/Volumes/workspace/dept/department/departments.csv")
display(deptdf2)
deptdf2.printSchema()

# COMMAND ----------

empdf = spark.read.option("header",True).option("inferSchema",True).csv("/Volumes/workspace/dept/department/employees.csv")
display(empdf)
empdf.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

display(empdf.select("EMPLOYEE_ID","FIRST_NAME"))
display(empdf.select(col("EMPLOYEE_ID").alias("EMP_ID"),col("FIRST_NAME").alias("F_NAME")))

# COMMAND ----------

display(empdf.select("EMPLOYEE_ID","FIRST_NAME","SALARY").withColumn("NEW_SALARY",col("SALARY")+1000 ))
display(empdf.withColumn("NEW_SALARY", col("SALARY") + 1000).select("EMPLOYEE_ID","FIRST_NAME","NEW_SALARY"))

# COMMAND ----------

display(empdf.withColumn("salary",col("SALARY")-1000).select("EMPLOYEE_ID","FIRST_NAME","SALARY"))
display(empdf.withColumnRenamed("SALARY","EMP_SALARY"))
display(empdf.drop("COMMISSION_PCT"))

# COMMAND ----------

display(empdf.filter(col("SALARY") < 5000))
display(empdf.filter((col("DEPARTMENT_ID") == 50) & (col("SALARY") < 5000)).select("EMPLOYEE_ID","FIRST_NAME","SALARY","DEPARTMENT_ID"))

# COMMAND ----------

display(empdf.filter("DEPARTMENT_ID <> 50").select("EMPLOYEE_ID","FIRST_NAME","SALARY","DEPARTMENT_ID"))
display(empdf.filter("DEPARTMENT_ID == 50 and SALARY < 5000").
        select("EMPLOYEE_ID","FIRST_NAME","SALARY","DEPARTMENT_ID"))

# COMMAND ----------

display(empdf.distinct())

# COMMAND ----------

display(empdf.dropDuplicates())

# COMMAND ----------

display(empdf.dropDuplicates(["DEPARTMENT_ID","HIRE_DATE"]))

# COMMAND ----------

display(empdf.dropDuplicates(["DEPARTMENT_ID","HIRE_DATE"]).select
        ("EMPLOYEE_ID","HIRE_DATE","DEPARTMENT_ID"))

# COMMAND ----------

from pyspark.sql.functions import count, max, min, avg, sum

empdf.count()

display(empdf.select(count("salary").alias("total_count")))

# COMMAND ----------

display(empdf.select(max("salary").alias("Max_salary")))

# COMMAND ----------

display(empdf.select(min("salary").alias("min_salary")))
display(empdf.select(avg("salary").alias("avg_salary")))
display(empdf.select(sum("salary").alias("sum_salary")))

# COMMAND ----------

display(empdf.groupBy("DEPARTMENT_ID").sum("SALARY"))
display(empdf.groupBy("DEPARTMENT_ID").max("SALARY"))
display(empdf.groupBy("DEPARTMENT_ID").min("SALARY"))
display(empdf.groupby("DEPARTMENT_ID","JOB_ID").sum("SALARY", "EMPLOYEE_ID"))
display(empdf.groupby("DEPARTMENT_ID").agg(
    sum("SALARY").alias("SUM_SALARY"),
    max("SALARY").alias("MAX_SALARY"),
    min("SALARY").alias("MIN_SALARY"),
    avg("SALARY").alias("AVG_SALARY")
))


# COMMAND ----------

display(empdf.groupBy("DEPARTMENT_ID").agg(
    sum("SALARY").alias("SUM_SALARY"),
    max("SALARY").alias("MAX_SALARY"),
    min("SALARY").alias("MIN_SALARY"),
    avg("SALARY").alias("AVG_SALARY")
).where(col("MAX_SALARY") >= 10000))

# COMMAND ----------

from pyspark.sql.functions import when

df = empdf.withColumn(
    "EMP_GRADE",
    when(col("SALARY") > 15000, "A")
    .when((col("SALARY") >= 10000)  & (col("SALARY") < 15000), "B")
    .otherwise("C")

)
display(df.select("EMPLOYEE_ID","SALARY","EMP_GRADE"))

# COMMAND ----------

empdf.createOrReplaceTempView("employee")
display(spark.sql("SELECT * FROM employee LIMIT 5"))
display(spark.sql("SELECT employee_id,salary FROM employee"))
display(spark.sql("SELECT department_id, SUM(salary) AS sum_salary FROM employee GROUP BY department_id"))
display(spark.sql("""
                  SELECT employee_id,department_id, RANK() OVER(PARTITION BY department_id ORDER BY salary DESC)
AS rank_salary
FROM employee
 """))

# COMMAND ----------

display(empdf.join(deptdf,empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner"))
display(empdf.join(deptdf,empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID, empdf.
DEPARTMENT_ID,deptdf.DEPARTMENT_NAME))

# COMMAND ----------

display(empdf.join(deptdf, empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID,"left").select(empdf.EMPLOYEE_ID, empdf.DEPARTMENT_ID, deptdf.DEPARTMENT_NAME))

# COMMAND ----------

display(empdf.join(deptdf,empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "right").select(empdf.EMPLOYEE_ID, empdf.DEPARTMENT_ID,deptdf.DEPARTMENT_NAME))

# COMMAND ----------

display(empdf.join(deptdf,empdf.DEPARTMENT_ID == deptdf.DEPARTMENT_ID,'inner'))

# COMMAND ----------

display(empdf.join(deptdf, empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "fullouter").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID, deptdf.DEPARTMENT_NAME))

# COMMAND ----------

display(deptdf.filter(deptdf.MANAGER_ID != "_"))

# COMMAND ----------

emp1 = empdf.alias("emp1")
emp2 = empdf.alias("emp2")
filtered_emp1 = emp1.filter(
    col("manager_id").cast("bigint").isNotNull()
)
filtered_emp2 = emp2.filter(
    col("employee_id").cast("bigint").isNotNull()
)
display(
    filtered_emp1.join(filtered_emp2,col("emp1.manager_id").cast("bigint") == col("emp2.employee_id").cast("bigint"), "inner")
    .select(col("emp1.manager_id"),col("emp2.first_name"), col("emp2.last_name"))
    .dropDuplicates()
)

# COMMAND ----------

from pyspark.sql.types import StructType, StructField,StringType,IntegerType

location_data = [(1700,"INDIA"),(1800,"USA")]
location_schema = StructType([
    StructField("LOCATION_ID", IntegerType(),True),
    StructField("LOCATION_NAME", StringType(), True)
])
locdf = spark.createDataFrame(data=location_data,
schema=location_schema)

display(
    empdf.join(deptdf,(empdf.DEPARTMENT_ID == deptdf.
    DEPARTMENT_ID) & (deptdf.LOCATION_ID == 1700), "inner")
    .join(locdf,deptdf.LOCATION_ID == locdf.LOCATION_ID, "inner")
    .select(empdf.EMPLOYEE_ID, empdf.DEPARTMENT_ID,deptdf.DEPARTMENT_NAME,locdf.LOCATION_NAME)
)

# COMMAND ----------

from pyspark.sql.functions import udf

def upperCase(in_str):
    return in_str.upper() if in_str else None

upperCaseUDF = udf(upperCase,StringType())
display(
    empdf.select(
        col("EMPLOYEE_ID"),
        col("FIRST_NAME"),
        col("LAST_NAME"),
        upperCaseUDF(col("FIRST_NAME")).alias("FIRST_NAME_UPPER"),
        upperCaseUDF(col("LAST_NAME")).alias("LAST_NAME_UPPER")
    )
)

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import rank, sum as sum_

windowSpec = Window.partitionBy("DEPARTMENT_ID").orderBy(col
("SALARY").desc())
display(empdf.withColumn("salary_rank", rank().over(windowSpec)).select("DEPARTMENT_ID","SALARY","salary_rank"))

windowSpecSum = Window.partitionBy("DEPARTMENT_ID")
display(empdf.withColumn("SUM",sum_("SALARY").over
(windowSpecSum)).select("DEPARTMENT_ID","SALARY", "SUM"))

# COMMAND ----------

resultdf = empdf.join(deptdf, empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID,deptdf.DEPARTMENT_NAME)
resultdf.write.mode("overwrite").partitionBy("DEPARTMENT_NAME").option("header", True).format("csv").save("/Volumes/workspace/dept/result")

# COMMAND ----------

resultdf = empdf.join(deptdf, empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID,deptdf.DEPARTMENT_NAME)
resultdf.write.mode("ignore").partitionBy("DEPARTMENT_NAME").option("header", True).format("csv").save("/Volumes/workspace/dept/result")

# COMMAND ----------

resultdf = empdf.join(deptdf, empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID,deptdf.DEPARTMENT_NAME)
resultdf.write.mode("errorifexists").partitionBy("DEPARTMENT_NAME").option("header", True).format("csv").save("/Volumes/workspace/dept/result")

# COMMAND ----------

resultdf = empdf.join(deptdf, empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID,deptdf.DEPARTMENT_NAME)
resultdf.write.mode("overwrite").partitionBy("DEPARTMENT_NAME").option("header", True).format("parquet").save("/Volumes/workspace/dept/result_parquet")

# COMMAND ----------

parquetdf = spark.read.option("header", True).option("inferSchema", True).parquet("/Volumes/workspace/dept/result_parquet/DEPARTMENT_NAME=Finance/part-00000-tid-8079936421480573264-c4baa8eb-adbb-47ec-9d59-5f33c9743a56-320-3.c000.snappy.parquet")
display(parquetdf)
parquetdf.printSchema()

# COMMAND ----------

parquetdf = spark.read.option("header", True).option("inferSchema", True).parquet("/Volumes/workspace/dept/result_parquet/DEPARTMENT_NAME=Finance/part-00000-tid-8079936421480573264-c4baa8eb-adbb-47ec-9d59-5f33c9743a56-320-3.c000.snappy.parquet")
display(parquetdf)
parquetdf.printSchema()

# COMMAND ----------

resultdf = empdf.join(deptdf,empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID, deptdf.DEPARTMENT_NAME)
resultdf.write.mode("overwrite").partitionBy("DEPARTMENT_NAME").option("header", True).format("delta").save("/Volumes/workspace/dept/result_delta")

# COMMAND ----------

resultdf = empdf.join(deptdf,empdf.DEPARTMENT_ID == deptdf.
DEPARTMENT_ID, "inner").select(empdf.EMPLOYEE_ID,empdf.DEPARTMENT_ID, deptdf.DEPARTMENT_NAME)
resultdf.write.mode("overwrite").partitionBy("DEPARTMENT_NAME").option("header", True).format("delta").save("/Volumes/workspace/dept/result_delta")

# COMMAND ----------

jsondf = spark.read.json("/Volumes/workspace/dept/result_delta/_delta_log/00000000000000000001.json")
display(jsondf)
jsondf.printSchema()
display(jsondf.select(jsondf.Text1,jsondf.Array1))
display(jsondf.select(jsondf.Text1, jsondf.Array1[2]))
from pyspark.sql.functions import explode
display(jsondf.select(jsondf.Text1, explode(jsondf.Array1)))

# COMMAND ----------

spark.conf.get(
  "spark.sql.shuffle.partitions"
)

# COMMAND ----------

resultDf.write.format("delta").mode("overwrite").saveAsTable("intellibi_catalog.intellibi_schema.Result_Delta_Table")

# COMMAND ----------

describe detail Result_Delta_Table

# COMMAND ----------

