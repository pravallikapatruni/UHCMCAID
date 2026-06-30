// Databricks notebook source
// MAGIC %md
// MAGIC
// MAGIC # Data Validation Utility
// MAGIC
// MAGIC DVU is a generalized library for data validation and data transformation. It utilizes a **component-based** architecture to achieve this.\
// MAGIC Each component is written in Scala utilizing the Spark framework. 
// MAGIC
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC ## Components:

// COMMAND ----------

// MAGIC %md
// MAGIC ### dvu-core
// MAGIC
// MAGIC The *dvu-core* library consists of two main **objects**, the *RunManager* and the *ComponentManager*, as well as a **trait**, *TaskTrait*. \
// MAGIC The *RunManager* handles stitching components together. It runs a depth-first tree of components sequentially. \
// MAGIC The *ComponentManager* maintains and registers each component and allows access to each component by name. \
// MAGIC The *TaskTrait* is implemented by each component in order to maintain a commonality between each.
// MAGIC

// COMMAND ----------

displayHTML("""
  <head>
      <script src="https://cdn.jsdelivr.net/npm/mermaid/dist/mermaid.min.js"></script>
    <script>
      mermaid.initialize({
        startOnLoad: true,
        securityLevel: 'loose'
      });
    </script>
  </head>
  <body>
    <h4>dvu-core class diagram</h4>
      <div class="mermaid">
          classDiagram
            class RunManager{
              Map[String, TaskTrait] components
              Run run
              +addTask(SparkSession session, String id, String componentName, Map[String, Any] dataMap, String parentId)
              +getTaskById(String idToFind, Task task) Task
              +run(SparkSession session, Dataset[Row] initDf)
              -runRecursive(SparkSession session, Task task)
            }
            class Run{
              Task root
            }
            class Task{
              String id
              String componentName
              Map[String, Any] dataMap
              Dataset[Row] outputDf
              Task parent
              List[Task] children
            }
            RunManager --> "1"  Run : Contains
            Run --> "1" Task : Contains
            Task --> "many" Task : Contains
            
            class ComponentManager{
              Map[String, TaskTrait] components
              -bool initBeenCalled
              +registerComponent(String name, TaskTrait component)
              +init()
              +getComponentHelp(String name)
              +executeComponent(String name, SparkSession session, Dataset[Row] dataset, Map[String, Any] dataMap) Dataset[Row]
              +getComponent(String name) TaskTrait
            }
            
            class TaskTrait{
              +executeTask(SparkSession session, Dataset[Row] dataset, Map[String, Any] dataMap name) Dataset[Row]
              +taskHelp()
            }
      </div>
   </body>
""")

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC The *dvu-core* isn't used within Azure/Databricks outside of the *TaskTrait* being implemented and won't be elaborated upon further. 
// MAGIC ___

// COMMAND ----------

// MAGIC %md
// MAGIC ### DataReader
// MAGIC
// MAGIC The *DataReader* library consists of two main **objects**, the *DataReader* and the *DataReaderComponent*, as well as a **trait**, *DataReaderTrait*. \
// MAGIC The *DataReader* handles the internal functionality of the DataReader \
// MAGIC The *DataReaderComponent* acts as a layer between the *dvu-core* and the *DataReader*. It implements the *TaskTrait* mentioned in the *dvu-core*. It can be considered a wrapper around the internal functionality of the *DataReader* and will be called from the *ComponentManager*. \
// MAGIC **note:** for Azure, the *DataReaderComponent* isn't used. \
// MAGIC The *DataReaderTrait* is implemented by each unique type of *DataReader*. This is used in order to maintain a commonality between each implementation of a DataReader.
// MAGIC

// COMMAND ----------

displayHTML("""
  <head>
      <script src="https://cdn.jsdelivr.net/npm/mermaid/dist/mermaid.min.js"></script>
    <script>
      mermaid.initialize({
        startOnLoad: true,
        securityLevel: 'loose'
      });
    </script>
  </head>
  <body>
    <h4>DataReader class diagram</h4>
      <div class="mermaid">
          classDiagram
            class DataReader{
              +parseDataObject(String jsonString) DataObject
              +readDataObject(DataObject data, SparkSession session) Dataset[Row]
              +getCustomDataReader(String fileType, String jarPathOrig) DataReaderTrait
            }
            class DataReaderTrait{
              +getData(SparkSession session, dataObject[DataObject]) Dataset[Row]
            }
            class DataReaderComponent{
              +executeTask(SparkSession sessin, Dataset[Row] dataset, Map[String, Any] dataMap) Dataset[Row]
              +taskHelp()
            }
            
         </div>
        <div class="mermaid">
          classDiagram     
            class DataObject{
              String name
              String fileType
              Map[String, String] typeParameters
              String filePath
              String mappingPath
              Option[String] jarPath
            }
      </div>
   </body>
""")

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC #### DataReader General Usage
// MAGIC Import the DataReader

// COMMAND ----------

//Importing common Spark libaries
import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

import net.liftweb.json._

//Importing the DataReader
import com.optum.ivm.DataReader._

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC Define a DataObject from a JSON String

// COMMAND ----------

//JSON string definging a data object
val dataObjectJsonString: String = s"""{
    "filePath": "dbfs:/mnt/dvu/Data/test/testfile_enriched.txt",
    "fileType": "csv",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
        "header":"true",
        "sep":","
    }
}"""


// COMMAND ----------

// MAGIC %md
// MAGIC  Parse the DataObject

// COMMAND ----------

//Parse the data object and store it
val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)

// COMMAND ----------

// MAGIC %md
// MAGIC Read the DataObject into a *Dataset[Row]*

// COMMAND ----------

//Read the above dataObject into a dataset
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)

// COMMAND ----------

// MAGIC %md
// MAGIC Display the Dataset

// COMMAND ----------

//Display the dataset
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC #### DataObject Definition
// MAGIC The DataObject is defined as such: 
// MAGIC \
// MAGIC \
// MAGIC `case class DataObject(name:String, fileType:String, typeParameters:Map[String, String], filePath: String, mappingPath: String, jarPath: Option[String] = None)`
// MAGIC \
// MAGIC \
// MAGIC The parameters making up this include:
// MAGIC \
// MAGIC \
// MAGIC name — Reference to the loaded dataset by name — example "name":"Provider" — This is only for your reference in its current state. 
// MAGIC   
// MAGIC fileType — The type of file to be loaded. 
// MAGIC   
// MAGIC - csv
// MAGIC - parquet
// MAGIC - json
// MAGIC - SQLite
// MAGIC - jdbc
// MAGIC - fixedWidth
// MAGIC - excel
// MAGIC - sas
// MAGIC - view
// MAGIC
// MAGIC typeParameters — additional parameters for specified fileType \
// MAGIC filePath — The location of the file in storage. \
// MAGIC mappingPath — The location of the csv file in storage used for renaming columns. \
// MAGIC jarPath — optional parameter — Used for custom data reader jar location. — This isn't needed for our current use cases.

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC #### Global typeParameters
// MAGIC
// MAGIC typeParameters has a few global parameters available that can be used for any DataReader where they make sense.  
// MAGIC     
// MAGIC - **dataSourceColumnName** - adds a column with the given value to the dataset containing the path which this dataset was loaded from
// MAGIC   - **note:** If using the mappingPath in conjunction with the dataSourceColumnName parameter, the file mapping should also include the dataSourceColumnName in the mapping as the mapping runs after the data source column is added.
// MAGIC - **numPartitions** - after the dataset is read in, repartitions the dataset to a given number of partitions 

// COMMAND ----------

// MAGIC %md
// MAGIC #### fileType Connection to DataReader
// MAGIC
// MAGIC Each file type correlates directly to an implementation of the *DataReaderTrait*. \
// MAGIC The defined typeParameters are parameters that are specific to the file type. 
// MAGIC
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC ###### csv
// MAGIC
// MAGIC This will be fully updated at a later date. Please use the following reference to the spark csv reader for available type parameters in the interim. 
// MAGIC
// MAGIC **Reference**: https://spark.apache.org/docs/latest/sql-data-sources-csv.html#data-source-option
// MAGIC

// COMMAND ----------

val dataObjectJsonString: String = s"""{
    "filePath": "dbfs:/mnt/dvu/Data/test/testfile_enriched.txt",
    "fileType": "csv",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
        "header":"true",
        "sep":","
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC ###### parquet
// MAGIC
// MAGIC |Property Name|Required?|Default Value|Description|
// MAGIC |---|---|---|---|
// MAGIC |datetimeRebaseMode|false|(value of spark.sql.parquet.datetimeRebaseModeInRead configuration)|The datetimeRebaseMode option allows to specify the rebasing mode for the values of the DATE, TIMESTAMP_MILLIS, TIMESTAMP_MICROS logical types from the Julian to Proleptic Gregorian calendar. Currently supported modes are: EXCEPTION: fails in reads of ancient dates/timestamps that are ambiguous between the two calendars. CORRECTED: loads dates/timestamps without rebasing.LEGACY: performs rebasing of ancient dates/timestamps from the Julian to Proleptic Gregorian calendar.|
// MAGIC |int96RebaseMode|false|	(value of spark.sql.parquet.int96RebaseModeInRead configuration)|The int96RebaseMode option allows to specify the rebasing mode for INT96 timestamps from the Julian to Proleptic Gregorian calendar. Currently supported modes are: EXCEPTION: fails in reads of ancient INT96 timestamps that are ambiguous between the two calendars. CORRECTED: loads INT96 timestamps without rebasing. LEGACY: performs rebasing of ancient timestamps from the Julian to Proleptic Gregorian calendar.|
// MAGIC |mergeSchema|false|(value of spark.sql.parquet.mergeSchema configuration)|Sets whether we should merge schemas collected from all Parquet part-files. This will override spark.sql.parquet.mergeSchema.|
// MAGIC
// MAGIC **Reference**: https://spark.apache.org/docs/latest/sql-data-sources-parquet.html#data-source-option

// COMMAND ----------

val dataObjectJsonString: String = s"""{
    "filePath": "dbfs:/mnt/dvu/Data/test/test_file.parquet",
    "fileType": "parquet",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC ###### json
// MAGIC
// MAGIC Available parameters:
// MAGIC
// MAGIC IsMultilineJson -- defaulted to true, sets the multiline json reader parameter \
// MAGIC shouldFlatten -- defaulted to false, determines if the json file being read in should be flattened on read. \
// MAGIC **Note:** This can cause a deeply nested dataset to expand significantly. \
// MAGIC jsonObjPropertySeparator -- defaulted to _ , used for shouldFlatten, objects will be separated by this character. 

// COMMAND ----------

throw new Exception("This exists in the package, but demo currently not available.")

val dataObjectJsonString: String = s"""{
    "filePath": "dbfs:/mnt/dvu/Data/test/test_json.json",
    "fileType": "json",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
        "shouldFlatten":"false"
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC ###### SQLite
// MAGIC
// MAGIC **Note:** SQLite is not available in databricks as a distributed connection will lock that database.
// MAGIC
// MAGIC Available parameters: \
// MAGIC  \
// MAGIC name -- the table name
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC ###### jdbc
// MAGIC
// MAGIC Available parameters: \
// MAGIC  \
// MAGIC tableName -- the table name \
// MAGIC driverName -- the jdbc driver name to be used
// MAGIC

// COMMAND ----------

throw new Exception("This exists in the package, but demo currently not available.")

val dataObjectJsonString: String = s"""{
    "filePath": "<jdbc string>",
    "fileType": "jdbc",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
        "tableName":"tablename",
        "driverName":"org.sqlite.JDBC"
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC ###### fixedWidth
// MAGIC
// MAGIC Fixed width has an outside requirement of a mapping file. This mapping file contains a field name, start position, and length of each field.
// MAGIC Examples of this can be found in dlsoipdimaintest2. \
// MAGIC  \
// MAGIC Available parameters: \
// MAGIC  \
// MAGIC fileUnionInFolder -- defaulted to false -- allows for multiple fixed width files to be unioned together by providing a folder location.

// COMMAND ----------

throw new Exception("This exists in the package, but demo currently not available. See 'humanapdi -- DR_Read_Regex' for example use case. ")

val dataObjectJsonString: String = s"""{
    "filePath": "dbfs:/mnt/dvu/Data/test/test_fixed_width.dat",
    "fileType": "fixedWidth",
    "mappingPath": "A required csv file that contains mapping information. To be explained in detail at a later date. Examples are available in dlsoipdimaintest2.",
    "name": "testfile",
    "typeParameters": {
        "fileUnionInFolder":"false"
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC ###### excel
// MAGIC
// MAGIC
// MAGIC |Property Name|Required?|Default Value|Description|
// MAGIC |---|---|---|---|
// MAGIC |**header**|true|None|Does the table have a header row?|
// MAGIC |dataAddress|false|"A1"|A range from which to grab data. (e.g "'My Sheet'!B3:C35")|
// MAGIC |treatEmptyValuesAsNulls|false|"true"|Empty cells will be converted to null.|
// MAGIC |setErrorCellsToFallbackValues|false|"false"|Errors will be converted to null (e.g. #N/A).|
// MAGIC |usePlainNumberFormat|false|"false"|Format cells without rounding and scientific notation.|
// MAGIC |inferSchema|false|"false"|Should the schema be inferred from the file?|
// MAGIC |addColorColumns|false|"false"|Use color columns|
// MAGIC |timestampFormat|false|"yyyy-mm-dd hh:mm:ss"|Timestamp format.|
// MAGIC |maxRowsInMemory|false|None|If set, uses a streaming reader which can help with big files. Fails with xls format.|
// MAGIC |maxByteArraySize|false|None|See https://poi.apache.org/apidocs/5.0/org/apache/poi/util/IOUtils.html#setByteArrayMaxOverride-int-|
// MAGIC |tempFileThreshold|false|None|Number of bytes at which a zip entry is regarded as too large for holding in memory and the data is instead put in a temp file.|
// MAGIC |excerptSize|false|"10"|Number of rows to infer schema from|
// MAGIC |workbookPassword|false|None|The workbook password.|
// MAGIC
// MAGIC \
// MAGIC **Reference**: https://github.com/crealytics/spark-excel

// COMMAND ----------

val dataObjectJsonString: String = s"""{
    "filePath": "dbfs:/mnt/dvu/Data/test/test_excel.xlsx",
    "fileType": "excel",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
        "header":"true"
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val df: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(df)

// COMMAND ----------

// MAGIC %md
// MAGIC ###### view
// MAGIC
// MAGIC |Property Name|Required?|Default Value|Description|
// MAGIC |---|---|---|---|
// MAGIC |**globalOrLocalView**|true|"global"|global view or local view?|
// MAGIC |**tempTableName**|true|None|The view name|

// COMMAND ----------

// A previously loaded view named testView
df.createOrReplaceGlobalTempView("testView")

val dataObjectJsonString: String = s"""{
    "filePath": "",
    "fileType": "view",
    "mappingPath": "",
    "name": "testfile",
    "typeParameters": {
        "globalOrLocalView":"global",
        "tempTableName":"testView"
    }
}"""

val dataObject: DataObject = DataReader.parseDataObject(dataObjectJsonString)
val viewDf: Dataset[Row] = DataReader.readDataObject(dataObject, spark)
display(viewDf)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC
// MAGIC ### Data Transformer
// MAGIC
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC #### Configuration Syntax
// MAGIC
// MAGIC The configuration file contains an array of objects named *dataObjects* which contain the following parameters in each.
// MAGIC
// MAGIC - alias: String — Reference to the given function, can be used for comments.
// MAGIC - functionName: String — The function the will run on the given dataset
// MAGIC 	- “dataTransformation” - a sql transformation
// MAGIC 	- “fixedValue” - sets a column all to a given value
// MAGIC 	- “dateFormat” - takes a given date format and sets to a target date format
// MAGIC 	- “filterData” - a where clause on the given dataset
// MAGIC 	- “distinctData” - remove duplicate columns from the dataset
// MAGIC 	- “limitData” - limit the number of rows in the dataset to a specific amount
// MAGIC 	- “repartitionData” - partition the dataset into a specific number of partitions
// MAGIC 	- “columnRenameOrDropOrSelect” - rename, drop, or select specific columns in the dataset
// MAGIC 	- “joinData” - join multiple datasets
// MAGIC 	- “sortData” - sort data ascending or descending
// MAGIC - functionParameters: Map[String, String] — additional parameters for specified functionType

// COMMAND ----------

// MAGIC %md
// MAGIC #### General Usage

// COMMAND ----------

// imports

import com.optum.ivm.components.DataTransformer._

// COMMAND ----------

//JSON string defining a data object
val dataObjectsJsonString: String = s"""
{
    "dataObjects": [
            {
                "alias": "transformation",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "_c0",
                    "queryExpression": "c1"
                }
            }
        ]
}  
"""

//Parse the data object and store it
val transformationDataObject = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dataObjectsJsonString)

//Perform configured transformations on a provided dataset
val viewTransformedDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, viewDf, transformationDataObject)

//Display the dataset
display(viewTransformedDf)

// COMMAND ----------

// MAGIC %md
// MAGIC #### Transformation Functions
// MAGIC
// MAGIC The following are the most commonly used functions available in the DataTransformer today. This list is not exhaustive, but should allow you to do the majority of tasks you need to accomplish. Should additional functionality be needed, this list can be expanded upon and the DataTransformer itself can be extended.
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC ###### dataTransformation
// MAGIC *dataTransformation* is the most commonly used data transformation. It acts as a sql expression using spark sql syntax.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - columnArray -- This is a , separated list of columns to perform this exact transformation on.
// MAGIC - queryExpression -- This is the sql expression to be performed on the above columns.
// MAGIC   - **Note:** This is only a sql expression and should not contain sql keywords like SELECT or WHERE.
// MAGIC - replaceColumnNameInQueryExpression -- defaulted to false -- If true, this will look for the string *columnName* and replace it with each value in the columnArray list.
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Store one column value into another",
// MAGIC     "functionName": "dataTransformation",
// MAGIC     "functionParameters": {
// MAGIC         "columnArray": "columnWithc1sValue",
// MAGIC         "queryExpression": "c1"
// MAGIC     }
// MAGIC }
// MAGIC ```
// MAGIC
// MAGIC A full list of spark sql built in functions can be found at: \
// MAGIC https://spark.apache.org/docs/latest/api/sql/index.html

// COMMAND ----------

// MAGIC %md
// MAGIC ###### fixedValue
// MAGIC *fixedValue* is used to place a given value into a single column. dataTransformation can be used as an alternative to this.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - columnName -- The specific column you would like to set the value of.
// MAGIC - value -- The value to be set.
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Store a string literal into a column",
// MAGIC     "functionName": "fixedValue",
// MAGIC     "functionParameters": {
// MAGIC         "columnName": "myColumn",
// MAGIC         "value": "My string value."
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### dateFormat
// MAGIC *dateFormat* is used to convert one date format to another. dataTransformation can be used as an alternative to this.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - columnName -- The specific column you would like convert the date of in place.
// MAGIC - originalDateFormat -- The original date format of columnName
// MAGIC - targetDateFormat -- The desired date format of columnName
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Convert a column from one date format to another",
// MAGIC     "functionName": "dateFormat",
// MAGIC     "functionParameters": {
// MAGIC         "columnName": "columnWithDate",
// MAGIC         "originalDateFormat": "MM-dd-yyyy",
// MAGIC         "targetDateFormat": "yyyyMMdd"
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### filterData
// MAGIC *filterData* is used as a where clause. This will shrink your overall dataset in the same manner of a where clause, so use with caution.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - whereClause -- The where clause you'd like to perform on your dataset.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Filter my dataset down to only where myColumn starts with 0",
// MAGIC     "functionName": "filterData",
// MAGIC     "functionParameters": {
// MAGIC         "whereClause": "substring(myColumn, 1, 1) = '0'",
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### distinctData
// MAGIC *distinctData* is used for calling distinct across the whole dataset. This will remove all duplicate records from the dataset.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - No parameters available.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Call distinct on my dataset",
// MAGIC     "functionName": "distinctData",
// MAGIC     "functionParameters": {
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### limitData
// MAGIC *limitData* is used for testing purposes where you'd like to take only a few records.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - limitValue -- This is taken in as a string and converted to an integer. The number of records to keep.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Limit my dataset down to 10 rows",
// MAGIC     "functionName": "limitData",
// MAGIC     "functionParameters": {
// MAGIC         "limitValue": "10",
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### repartitionData
// MAGIC *repartitionData* is used for setting a specific number of data partitions to be maintained in the dataset.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - numPartitions -- This is taken in as a string and converted to an integer. The number of partitions to set the dataset to.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Repartition my dataset to 20 partitions",
// MAGIC     "functionName": "repartitionData",
// MAGIC     "functionParameters": {
// MAGIC         "numPartitions": "20",
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### columnRenameOrDropOrSelect
// MAGIC *columnRenameOrDropOrSelect* is used for renaming columns, dropping columns, or calling select on certain columns. These functionalities will be split into their own individual functions in the near future.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - originalColArray -- This is used in tandem with renameColArray. It represents the original columns you would like to rename.
// MAGIC - renameColArray -- This is used in tandem with originalColArray. It represents the desired column names.
// MAGIC - dropColArray -- This is a comma separated array of columns you would like to drop.
// MAGIC - selectColArray -- This is a comma separated array of columns you would like to keep.
// MAGIC
// MAGIC **Note:** These typically should not exist in the same function together, but should they, order of operations is rename -> drop -> select.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Dropping columns",
// MAGIC     "functionName": "columnRenameOrDropOrSelect",
// MAGIC     "functionParameters": {
// MAGIC         "dropColArray": "myColumnToDrop,myOtherColumnToDrop"
// MAGIC     }
// MAGIC },
// MAGIC {
// MAGIC     "alias": "Columns I'd like to keep",
// MAGIC     "functionName": "columnRenameOrDropOrSelect",
// MAGIC     "functionParameters": {
// MAGIC         "selectColArray": "myFirstKeptColumn,mySecondKeptColumn"
// MAGIC     }
// MAGIC },
// MAGIC {
// MAGIC     "alias": "Columns I'd like to rename",
// MAGIC     "functionName": "columnRenameOrDropOrSelect",
// MAGIC     "functionParameters": {
// MAGIC         "originalColArray": "myOriginalColumnName,mySecondOriginalColumnName",
// MAGIC         "renameColArray": "myDesiredColumnName,mySecondDesiredColumnName"
// MAGIC     }
// MAGIC }
// MAGIC ```
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC ###### joinData
// MAGIC *joinData* is used to join two datasets together. **Note:** This will soon be deprecated in favor of a more compact function as there is too much happening in this individual transformation. It can be used for the time being.
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - joinType -- The type of join you'd like to perform. Ex. left
// MAGIC - joinOnSameColumnNames -- defaulted to false -- This parameter should be set to true if the column name is the same in both the left and right table.
// MAGIC - joinLeftColArray -- This is a comma separated list of columns from the left table that should contain the same number of columns as joinRightColArray.
// MAGIC - joinRightColArray -- This is a comma separated list of columns from the right table that should contain the same number of columns as joinLeftColArray.
// MAGIC - joinColArray -- This is used in place of the two parameters above if joinOnSameColumnNames is set to true.
// MAGIC - additionJoinCondition -- This is used to add a sql expression to the join criteria of left and right column arrays above. It will be applied in an AND at the end of the previod column joins.
// MAGIC
// MAGIC Reading right table parameters. In the current implementation of this function, a Data Reader is instantiated to pull the right table into memory. The following parameters are required and any additional typeParameters can be added to this function as well.
// MAGIC - name -- defaulted to temp -- The alias of the dataset.
// MAGIC - fileType -- The type of file you're attempting to read in as the right table. -- See DataReader file types above.
// MAGIC - filePath -- The location of the right tables data.
// MAGIC - mappingPath -- An optional mapping csv file for altering the names of the right table on load.
// MAGIC - Any additional typeParameters go here with their original parameter names defined above in the DataReader.
// MAGIC
// MAGIC The following additional parameters will be used to edit the right table as it is read in:
// MAGIC - rightSelectColArray -- This is a comma separated list of columns you would like to keep from the right table before the join occurs.
// MAGIC - rightDistinctValues -- defaulted to true -- This is used to determin if you'd like to call distinct to avoid duplicates on the right table before the join occurs.
// MAGIC - rightOriginalColArray -- This is to be used in tandem with rightRenameColArray. It is the field names being read in from the right table.
// MAGIC - rightRenameColArray -- This is to be used in tandem with rightOriginalColArray. It is the desired field names of the right table.
// MAGIC - whereClause -- An optional where clause to be called on the right table before the join occurs.
// MAGIC - shouldBroadcast -- This determines if the join should be broadcast to each worker node. This should be used with caution as if the right dataset is too large it could cause a memory overload.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Join two datasets.",
// MAGIC     "functionName": "joinData",
// MAGIC     "functionParameters": {
// MAGIC         "joinType": "left",
// MAGIC         "joinOnSameColumnNames": "false",
// MAGIC         "joinLeftColArray": "leftColumn1",
// MAGIC         "joinRightColArray": "rightColumn1",
// MAGIC         "joinColArray": "",
// MAGIC         "rightSelectColArray": "",
// MAGIC         "rightDistinctValues": "true",
// MAGIC         "rightOriginalColArray": "",
// MAGIC         "rightRenameColArray": "",
// MAGIC         "fileType": "csv",
// MAGIC         "mapFilePath": "abfss://dvu@dlsoipdimaintest2.dfs.core.windows.net/myRightDataset.csv",
// MAGIC         "mappingPath": "",
// MAGIC         "shouldBroadcast": "false",
// MAGIC         "delimiter": "|",
// MAGIC         "header": "true",
// MAGIC         "whereClause": ""
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### sortData
// MAGIC *sortData* is used for calling sort on a dataset, but also currently used for access to window functions across the dataset. This functionality will be split into multiple functions in the near future but can be safely used today. 
// MAGIC
// MAGIC **Available parameters:**
// MAGIC - sortKeyColArray -- This is an order array of fields you would like to sort by. In a window function this acts as an orderBy clause. :desc or :asc can be applied at the end of a column name to change the sort order. :asc will be defaulted for every column where one is present.
// MAGIC - shouldWindowPartition -- defaulted to no -- This is a yes or no value that determines if a window function should be performed.
// MAGIC If shouldWindowPartion is set to yes, the following parameters should be set as well:
// MAGIC - orderByColArray -- This acts as the partion by clause of the window function as confusing as the naming may be.
// MAGIC - rankFunctionName -- defaulted to row_number -- Dense is the only currently supported function outside of row_number and can be triggered with a value of dense here.
// MAGIC - rowNumColumnName -- defaulted to tmp_row_num -- This is the column where the window function value will be stored.
// MAGIC - dropRowNumColumn -- This is a yes or no value for whether or not to kep the rowNum column. This is used mainly for if the above was used for sorting purposes.
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Sort by row number function",
// MAGIC     "functionName": "sortData",
// MAGIC     "functionParameters": {
// MAGIC         "sortKeyColArray": "myPartitionColumn,mySecondarySortColumn:desc",
// MAGIC         "shouldWindowPartition": "yes",
// MAGIC         "orderByColArray": "myPartitionColumn",
// MAGIC         "dropRowNumColumn": ""
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### sqlExpressionOnColumns (Stub)
// MAGIC  
// MAGIC
// MAGIC **Available parameters:**
// MAGIC
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Call a sql expression on one, many, or all columns",
// MAGIC     "functionName": "sqlExpressionOnColumns",
// MAGIC     "functionParameters": {
// MAGIC
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

import org.apache.spark.sql._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

import net.liftweb.json._

import com.optum.ivm.DataReader._
import com.optum.ivm.components.DataTransformer._

// import com.optum.ivm.components.DataTransformer.{DataTransformer}
import com.optum.ivm.DataWriter._


generateMultipleColumnsFromArray.help


// COMMAND ----------

// MAGIC %md
// MAGIC ###### generateMultipleColumnsFromArray (Stub)
// MAGIC  
// MAGIC
// MAGIC **Available parameters:**
// MAGIC
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Split an array out into many columns horizontally",
// MAGIC     "functionName": "generateMultipleColumnsFromArray",
// MAGIC     "functionParameters": {
// MAGIC
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ###### generateColumnIfNotExists (Stub)
// MAGIC  
// MAGIC
// MAGIC **Available parameters:**
// MAGIC
// MAGIC
// MAGIC
// MAGIC **Example syntax:**
// MAGIC ```
// MAGIC {
// MAGIC     "alias": "Split an array out into many columns horizontally",
// MAGIC     "functionName": "generateColumnIfNotExists",
// MAGIC     "functionParameters": {
// MAGIC
// MAGIC     }
// MAGIC }
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC #### Common Transformation Examples
// MAGIC
// MAGIC I've provided three examples of common use cases for dataTransformation. Please feel free to add more examples as you see fit.

// COMMAND ----------

val dataObjectsJsonString: String = s"""
{
    "dataObjects": [
            {
                "alias": "Store one column value into another",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "columnWithc1sValue",
                    "queryExpression": "c1"
                }
            },
            {
                "alias": "Store a string literal into a desired column",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "stringLiteralColumn",
                    "queryExpression": "'My new string'"
                }
            },
            {
                "alias": "case when example -- Note these cases need to be nested so equal END per CASE",
                "functionName": "dataTransformation",
                "functionParameters": {
                    "columnArray": "myCaseColumn",
                    "queryExpression": "CASE WHEN c1 = '0' THEN c2 ELSE CASE WHEN c1 = '1' THEN c1 ELSE 'default value' END END"
                }
            },
        ]
}  
"""

val transformationDataObject = com.optum.ivm.components.DataTransformer.DataTransformer.parseDataObject(dataObjectsJsonString)

val viewTransformedDf = com.optum.ivm.components.DataTransformer.DataTransformer.performTransformations(spark, viewDf, transformationDataObject)

display(viewTransformedDf)

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC
// MAGIC ### Data Writer (Stub)
// MAGIC
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC
// MAGIC ### Data Aggregator (Stub)
// MAGIC
// MAGIC

// COMMAND ----------

// MAGIC %md
// MAGIC
// MAGIC
// MAGIC ### Data SQL Transformer (Stub)
// MAGIC
// MAGIC
