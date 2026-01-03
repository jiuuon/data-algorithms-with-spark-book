# Chapter 7: 외부 데이터 소스와 상호작용 (Interacting with External Data Sources)

Spark에서 알고리즘을 실행하려면 데이터 소스에서 입력 데이터를 읽고, DAG로 표현된 PySpark 변환 및 액션 집합 형태로 알고리즘을 적용한 다음, 원하는 출력을 대상 데이터 소스에 써야 합니다. 따라서 성능이 좋은 알고리즘을 작성하려면 외부 데이터 소스에서 읽고 쓰는 것을 이해하는 것이 중요합니다.

이전 장에서는 Spark의 내장 데이터 소스(RDD 및 DataFrame)와 상호작용하는 방법을 살펴보았습니다. 이 장에서는 Spark가 외부 데이터 소스와 어떻게 인터페이스하는지에 초점을 맞춥니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

*그림 7-1. Spark 외부 데이터 소스*

```
                    ┌─────────────────┐
                    │      Spark      │
                    │   DataFrames    │
                    │      RDDs       │
                    └────────┬────────┘
                             │
        ┌────────────────────┼────────────────────┐
        │          │         │         │          │
        ▼          ▼         ▼         ▼          ▼
   ┌────────┐ ┌────────┐ ┌──────┐ ┌────────┐ ┌────────┐
   │ Linux  │ │ Amazon │ │ HDFS │ │  Hive  │ │  JDBC  │
   │  FS    │ │   S3   │ │      │ │ Tables │ │   DB   │
   └────────┘ └────────┘ └──────┘ └────────┘ └────────┘
```

Spark는 데이터 소스 인터페이스를 통해 Linux 파일시스템, Amazon S3, HDFS, Hive 테이블, 관계형 데이터베이스(Oracle, MySQL, PostgreSQL 등)와 같은 광범위한 외부 저장 시스템에서 데이터를 읽을 수 있습니다. 이 장에서는 데이터를 읽고 추가 처리를 위해 RDD 또는 DataFrame으로 변환하는 방법을 보여줍니다. 또한 Spark 데이터를 파일, Amazon S3, JDBC 호환 데이터베이스와 같은 외부 저장 시스템에 다시 쓰는 방법도 보여드리겠습니다.

---

## 관계형 데이터베이스 (Relational Databases)

관계형 데이터베이스부터 시작하겠습니다. 관계형 데이터베이스는 SQL CREATE TABLE 문을 사용하여 생성된 공식적으로 설명된 테이블 집합으로 구성된 데이터 항목 컬렉션입니다. 테이블 자체를 재구성할 필요 없이 여러 다른 방식으로 데이터에 액세스하거나 재조합할 수 있습니다.

오픈 소스 관계형 데이터베이스(MySQL, PostgreSQL 등)는 현재 소셜 미디어 네트워크 기록, 금융 기록, 의료 기록, 개인 정보, 제조 데이터와 같은 데이터를 저장하는 데 주로 선택됩니다. MS SQL Server 및 Oracle과 같은 잘 알려진 라이선스 독점 관계형 데이터베이스도 많이 있습니다.

*그림 7-2. 관계형 데이터베이스 테이블 예제*

```
┌─────────────────────────────────────────────────────┐
│                    employees 테이블                  │
├──────────┬──────────┬────────────┬─────────────────┤
│ emp_id   │ name     │ dept       │ salary          │
│ (PK)     │          │            │                 │
├──────────┼──────────┼────────────┼─────────────────┤
│ 1        │ Alex     │ Sales      │ 50000           │
│ 2        │ Jane     │ Marketing  │ 60000           │
│ 3        │ Bob      │ Sales      │ 55000           │
└──────────┴──────────┴────────────┴─────────────────┘
```

비공식적으로 관계형 데이터베이스 테이블에는 행 집합과 명명된 열이 있습니다. 테이블의 각 행은 고유한 키(기본 키라고 함)를 가질 수 있습니다. 테이블의 행은 연결된 행의 고유 키에 대한 열을 추가하여 다른 테이블의 행에 연결될 수 있습니다(이러한 열을 외래 키라고 함).

### DataFrameReader 및 DataFrameWriter 클래스

PySpark는 관계형 데이터베이스 및 기타 외부 데이터 소스에서 데이터를 읽고 쓰기 위한 두 클래스를 제공합니다:

```python
class pyspark.sql.DataFrameReader(spark)
    # 외부 저장 시스템(파일시스템, 키/값 저장소 등)에서
    # DataFrame으로 데이터를 읽는 데 사용되는 인터페이스
    # spark.read()로 액세스

class pyspark.sql.DataFrameWriter(df)
    # DataFrame을 외부 저장 시스템에 쓰는 데 사용되는 인터페이스
    # DataFrame.write()로 액세스
```

### 데이터베이스에서 읽기 (Reading from a Database)

PySpark를 사용하면 관계형 데이터베이스 테이블에서 데이터를 읽고 새 DataFrame을 만들 수 있습니다. `pyspark.sql.DataFrameReader.load()` 메서드를 사용하여 JDBC 호환 데이터베이스에서 테이블을 읽을 수 있습니다:

```python
load(path=None, format=None, schema=None, **options)
# DataFrame을 반환

Parameters:
    path – 파일시스템 기반 데이터 소스를 위한 선택적 문자열 또는 문자열 리스트
    format – 데이터 소스 형식을 위한 선택적 문자열. 기본값은 'parquet'
    schema – 입력 스키마를 위한 선택적 pyspark.sql.types.StructType
             또는 DDL 형식 문자열 (예: `col-1 INT, col-2 DOUBLE`)
    options – 모든 기타 문자열 옵션
```

#### 1단계: 데이터베이스 테이블 생성

MySQL 데이터베이스 서버에 연결하고 7개의 행이 있는 `dept` 테이블을 생성합니다:

```bash
$ mysql -uroot -p
Enter password: <your-root-password>
Welcome to the MySQL monitor.
Server version: 5.7.18 MySQL Community Server (GPL)

mysql> show databases;
+--------------------+
| Database           |
+--------------------+
| information_schema |
| mysql              |
| performance_schema |
+--------------------+
```

데이터베이스 및 테이블 생성:

```sql
mysql> create database metadb;
mysql> use metadb;
Database changed

mysql> create table dept (
    ->   dept_number int,
    ->   dept_name varchar(128),
    ->   dept_location varchar(128),
    ->   manager varchar(128)
    -> );

mysql> desc dept;
+---------------+--------------+------+-----+---------+-------+
| Field         | Type         | Null | Key | Default | Extra |
+---------------+--------------+------+-----+---------+-------+
| dept_number   | int(11)      | YES  |     | NULL    |       |
| dept_name     | varchar(128) | YES  |     | NULL    |       |
| dept_location | varchar(128) | YES  |     | NULL    |       |
| manager       | varchar(128) | YES  |     | NULL    |       |
+---------------+--------------+------+-----+---------+-------+
```

데이터 삽입:

```sql
mysql> INSERT INTO dept
    -> (dept_number, dept_name, dept_location, manager)
    -> VALUES
    -> (10, 'ACCOUNTING', 'NEW YORK, NY', 'alex'),
    -> (20, 'RESEARCH',   'DALLAS, TX', 'alex'),
    -> (30, 'SALES',      'CHICAGO, IL', 'jane'),
    -> (40, 'OPERATIONS', 'BOSTON, MA', 'jane'),
    -> (50, 'MARKETING', 'Sunnyvale, CA', 'jane'),
    -> (60, 'SOFTWARE', 'Stanford, CA', 'jane'),
    -> (70, 'HARDWARE', 'BOSTON, MA', 'sophia');

mysql> select * from dept;
+-------------+------------+---------------+---------+
| dept_number | dept_name  | dept_location | manager |
+-------------+------------+---------------+---------+
|          10 | ACCOUNTING | NEW YORK, NY  | alex    |
|          20 | RESEARCH   | DALLAS, TX    | alex    |
|          30 | SALES      | CHICAGO, IL   | jane    |
|          40 | OPERATIONS | BOSTON, MA    | jane    |
|          50 | MARKETING  | Sunnyvale, CA | jane    |
|          60 | SOFTWARE   | Stanford, CA  | jane    |
|          70 | HARDWARE   | BOSTON, MA    | sophia  |
+-------------+------------+---------------+---------+
7 rows in set (0.00 sec)
```

#### 2단계: 데이터베이스 테이블을 DataFrame으로 읽기

JDBC 드라이버 JAR 파일이 필요합니다. PySpark 셸에 JAR 파일을 전달하여 시작합니다:

```bash
export JAR=/book/code/jars/mysql-connector-java-5.1.42.jar
$SPARK_HOME/bin/pyspark --jars $JAR
```

SparkSession을 사용하여 관계형 테이블을 읽고 새 DataFrame을 생성합니다:

```python
dataframe_mysql = spark \
   .read \                                            # DataFrameReader 반환
   .format("jdbc") \                                  # JDBC 호환 데이터 읽기
   .option("url", "jdbc:mysql://localhost/metadb") \ # 데이터베이스 URL
   .option("driver", "com.mysql.jdbc.Driver") \      # JDBC 드라이버
   .option("dbtable", "dept") \                      # 테이블 이름
   .option("user", "root") \                         # 사용자 이름
   .option("password", "mp22_pass") \                # 비밀번호
   .load()                                           # DataFrame으로 로드
```

생성된 DataFrame 확인:

```python
>>> dataframe_mysql.count()
7

>>> dataframe_mysql.show()
+-----------+----------+-------------+-------+
|dept_number| dept_name|dept_location|manager|
+-----------+----------+-------------+-------+
|         10|ACCOUNTING| NEW YORK, NY|   alex|
|         20|  RESEARCH|   DALLAS, TX|   alex|
|         30|     SALES|  CHICAGO, IL|   jane|
|         40|OPERATIONS|   BOSTON, MA|   jane|
|         50| MARKETING|Sunnyvale, CA|   jane|
|         60|  SOFTWARE| Stanford, CA|   jane|
|         70|  HARDWARE|   BOSTON, MA| sophia|
+-----------+----------+-------------+-------+

>>> dataframe_mysql.printSchema()
root
 |-- dept_number: integer (nullable = true)
 |-- dept_name: string (nullable = true)
 |-- dept_location: string (nullable = true)
 |-- manager: string (nullable = true)
```

#### 3단계: DataFrame 쿼리

**SQL 유사 메서드 사용**:

```python
# 두 열 선택
>>> dataframe_mysql.select("dept_number", "manager").show()
+-----------+-------+
|dept_number|manager|
+-----------+-------+
|         10|   alex|
|         20|   alex|
|         30|   jane|
|         40|   jane|
|         50|   jane|
|         60|   jane|
|         70| sophia|
+-----------+-------+

# 그룹화 및 최소값 찾기
>>> dataframe_mysql.select("dept_number", "manager") \
...                .groupBy("manager") \
...                .min("dept_number") \
...                .collect()
[
 Row(manager='jane', min(dept_number)=30),
 Row(manager='sophia', min(dept_number)=70),
 Row(manager='alex', min(dept_number)=10)
]

# 그룹화 및 빈도 계산
>>> dataframe_mysql.select("dept_number", "manager") \
...                .groupBy("manager") \
...                .count() \
...                .orderBy("manager") \
...                .show()
+-------+-----+
|manager|count|
+-------+-----+
|   alex|    2|
|   jane|    4|
| sophia|    1|
+-------+-----+
```

**완전한 SQL 쿼리 실행**:

DataFrame을 테이블로 등록한 다음 SQL 쿼리를 실행합니다:

```python
>>> dataframe_mysql.registerTempTable("mydept")

>>> spark.sql("select * from mydept where dept_number > 30").show()
+-----------+----------+-------------+-------+
|dept_number| dept_name|dept_location|manager|
+-----------+----------+-------------+-------+
|         40|OPERATIONS|   BOSTON, MA|   jane|
|         50| MARKETING|Sunnyvale, CA|   jane|
|         60|  SOFTWARE| Stanford, CA|   jane|
|         70|  HARDWARE|   BOSTON, MA| sophia|
+-----------+----------+-------------+-------+

# LIKE 패턴 매칭 사용
>>> spark.sql("select * from mydept where dept_location like '%CA'").show()
+-----------+----------+-------------+-------+
|dept_number| dept_name|dept_location|manager|
+-----------+----------+-------------+-------+
|         50| MARKETING|Sunnyvale, CA|   jane|
|         60|  SOFTWARE| Stanford, CA|   jane|
+-----------+----------+-------------+-------+

# GROUP BY 사용
>>> spark.sql("select manager, count(*) as count from mydept group by manager").show()
+-------+-----+
|manager|count|
+-------+-----+
|   jane|    4|
| sophia|    1|
|   alex|    2|
+-------+-----+
```

### DataFrame을 데이터베이스에 쓰기 (Writing a DataFrame to a Database)

`DataFrameWriter.save()` 메서드를 사용하여 Spark DataFrame을 관계형 데이터베이스 테이블과 같은 외부 데이터 소스에 쓸 수 있습니다.

```python
# Python 컬렉션에서 DataFrame 생성
>>> triplets = [ ("alex", 60, 18000),
...              ("adel", 40, 45000),
...              ("adel", 50, 77000),
...              ("jane", 40, 52000),
...              ("jane", 60, 81000),
...              ("alex", 50, 62000),
...              ("mary", 50, 92000),
...              ("mary", 60, 63000),
...              ("mary", 40, 55000),
...              ("mary", 40, 55000)
...            ]

>>> tripletsDF = spark.createDataFrame(triplets, ['name', 'age', 'salary'])
>>> tripletsDF.show()
+----+---+------+
|name|age|salary|
+----+---+------+
|alex| 60| 18000|
|adel| 40| 45000|
|adel| 50| 77000|
|jane| 40| 52000|
|jane| 60| 81000|
|alex| 50| 62000|
|mary| 50| 92000|
|mary| 60| 63000|
|mary| 40| 55000|
|mary| 40| 55000|
+----+---+------+
```

DataFrame을 관계형 테이블로 변환:

```python
tripletsDF \
    .write \                                           # DataFrameWriter 반환
    .format("jdbc") \                                  # JDBC 호환 DB에 쓰기
    .option("driver", "com.mysql.jdbc.Driver") \       # JDBC 드라이버
    .mode("overwrite") \                               # 기존 테이블 덮어쓰기
    .option("url", "jdbc:mysql://localhost/metadb") \  # 데이터베이스 URL
    .option("dbtable", "triplets") \                   # 대상 테이블 이름
    .option("user", "root") \                          # 사용자 이름
    .option("password", "mp22_pass") \                 # 비밀번호
    .save()                                            # 저장
```

**Spark JDBC 쓰기 모드**:

| 모드 | 설명 |
|------|------|
| `append` | 이 DataFrame의 내용을 기존 데이터에 추가 |
| `overwrite` | 기존 데이터 덮어쓰기 |
| `ignore` | 데이터가 이미 존재하면 이 작업을 자동으로 무시 |
| `error` (기본값) | 데이터가 이미 존재하면 예외 발생 |

MySQL에서 생성된 테이블 확인:

```sql
mysql> use metadb;
mysql> desc triplets;
+--------+------------+------+-----+---------+-------+
| Field  | Type       | Null | Key | Default | Extra |
+--------+------------+------+-----+---------+-------+
| name   | text       | YES  |     | NULL    |       |
| age    | bigint(20) | YES  |     | NULL    |       |
| salary | bigint(20) | YES  |     | NULL    |       |
+--------+------------+------+-----+---------+-------+

mysql> select * from triplets;
+------+------+--------+
| name | age  | salary |
+------+------+--------+
| jane |   40 |  52000 |
| adel |   50 |  77000 |
| jane |   60 |  81000 |
...
+------+------+--------+
10 rows in set (0.00 sec)
```

---

## 텍스트 파일 읽기 (Reading Text Files)

Spark를 사용하면 텍스트 파일을 읽고 DataFrame을 만들 수 있습니다:

```python
# 텍스트 파일
$ cat people.txt
Alex,30,Tennis
Betty,40,Swimming
Dave,20,Walking
Jeff,77,Baseball
```

RDD[Row]를 먼저 생성합니다:

```python
>>> from pyspark.sql import Row

>>> def create_row(rec):
...     p = rec.split(",")
...     return Row(name=p[0], age=int(p[1]), hobby=p[2])

>>> input_path = "people.txt"
>>> records = spark.sparkContext.textFile(input_path)
>>> records.collect()
[
  'Alex,30,Tennis',
  'Betty,40,Swimming',
  'Dave,20,Walking',
  'Jeff,77,Baseball'
]

>>> people = records.map(create_row)
>>> people.collect()
[
  Row(age=30, hobby='Tennis', name='Alex'),
  Row(age=40, hobby='Swimming', name='Betty'),
  Row(age=20, hobby='Walking', name='Dave'),
  Row(age=77, hobby='Baseball', name='Jeff')
]
```

RDD[Row]에서 DataFrame 생성:

```python
>>> people_df = spark.createDataFrame(people)
>>> people_df.show()
+---+--------+-----+
|age|   hobby| name|
+---+--------+-----+
| 30|  Tennis| Alex|
| 40|Swimming|Betty|
| 20| Walking| Dave|
| 77|Baseball| Jeff|
+---+--------+-----+

>>> people_df.printSchema()
root
 |-- age: long (nullable = true)
 |-- hobby: string (nullable = true)
 |-- name: string (nullable = true)
```

SQL 쿼리로 DataFrame 조작:

```python
>>> people_df.registerTempTable("people_table")
>>> spark.sql("select * from people_table where age > 35").show()
+---+--------+-----+
|age|   hobby| name|
+---+--------+-----+
| 40|Swimming|Betty|
| 77|Baseball| Jeff|
+---+--------+-----+
```

---

## CSV 파일 읽기 및 쓰기 (Reading and Writing CSV Files)

CSV(Comma-Separated Values) 파일은 데이터를 테이블 구조 형식으로 저장할 수 있는 텍스트 파일입니다.

**헤더가 있는 CSV 파일 예제** (`cats.with.header.csv`):

```
#name,age,gender,weight    <- 헤더 레코드 (열 이름 설명)
cuttie,2,female,6          <- 첫 번째 레코드
mono,3,male,9              <- 두 번째 레코드
fuzzy,1,female,4           <- 세 번째 레코드
```

**헤더가 없는 CSV 파일 예제** (`cats.no.header.csv`):

```
cuttie,2,female,6
mono,3,male,9
fuzzy,1,female,4
```

### CSV 파일 읽기 (Reading CSV Files)

**헤더가 있는 CSV 파일 읽기**:

```python
input_path = '/pyspark_book/code/chap08/cats.with.header.csv'
cats = spark \
    .read \                              # DataFrameReader 반환
    .format("csv") \                     # 입력 형식 지정
    .option("header", "true") \          # 헤더가 있음을 표시
    .option("inferSchema", "true") \     # 스키마 자동 추론
    .load(input_path)                    # CSV 파일 경로 제공

>>> cats.show()
+------+---+------+------+
|  name|age|gender|weight|
+------+---+------+------+
|cuttie|  2|female|     6|
|  mono|  3|  male|     9|
| fuzzy|  1|female|     4|
+------+---+------+------+

>>> cats.printSchema()
root
 |-- name: string (nullable = true)
 |-- age: integer (nullable = true)
 |-- gender: string (nullable = true)
 |-- weight: integer (nullable = true)

>>> cats.count()
3
```

**헤더가 없는 CSV 파일 읽기**:

```python
input_path = '/pyspark_book/code/chap08/cats.no.header.csv'
cats2 = spark \
    .read \
    .format("csv") \
    .option("header", "false") \          # 헤더가 없음을 표시
    .option("inferSchema", "true") \
    .load(input_path)

>>> cats2.show()
+------+---+------+---+
|   _c0|_c1|   _c2|_c3|    <- 기본 열 이름
+------+---+------+---+
|cuttie|  2|female|  6|
|  mono|  3|  male|  9|
| fuzzy|  1|female|  4|
+------+---+------+---+
```

**명시적 스키마 정의**:

```python
>>> from pyspark.sql.types import StructType
>>> from pyspark.sql.types import StructField
>>> from pyspark.sql.types import StringType
>>> from pyspark.sql.types import IntegerType

>>> catsSchema = StructType([
...     StructField("name", StringType(), True),
...     StructField("age", IntegerType(), True),
...     StructField("gender", StringType(), True),
...     StructField("weight", IntegerType(), True)
... ])

>>> input_path = '/book/code/chap07/cats.no.header.csv'
>>> cats3 = spark \
...     .read \
...     .format("csv") \
...     .option("header", "false") \
...     .option("inferSchema", "true") \
...     .load(input_path, schema=catsSchema)

>>> cats3.show()
+------+---+------+------+
|  name|age|gender|weight|    <- 명시적 열 이름
+------+---+------+------+
|cuttie|  2|female|     6|
|  mono|  3|  male|     9|
| fuzzy|  1|female|     4|
+------+---+------+------+
```

### CSV 파일 쓰기 (Writing CSV Files)

`DataFrameWriter` 클래스의 `.csv()` 메서드를 사용합니다:

```python
csv(path, mode=None, compression=None, sep=None, ...)
# DataFrame의 내용을 지정된 경로에 CSV 형식으로 저장

Parameters:
    path – Hadoop 지원 파일시스템의 경로
    mode – 데이터가 이미 존재할 때 저장 작업의 동작 지정
           "append": 기존 데이터에 추가
           "overwrite": 기존 데이터 덮어쓰기
           "ignore": 데이터가 이미 존재하면 무시
           "error": 데이터가 이미 존재하면 예외 발생
    compression – 파일에 저장할 때 사용할 압축 코덱
    sep – 각 필드와 값의 구분자로 단일 문자 설정
```

DataFrame을 CSV 파일로 저장:

```python
>>> cats4.show()
+------+---+------+------+
|  name|age|gender|weight|
+------+---+------+------+
|cuttie|  2|female|     6|
|  mono|  3|  male|     9|
| fuzzy|  1|female|     4|
+------+---+------+------+

>>> cats4.write.csv("file:///tmp/cats4", sep=';')
```

생성된 파일 확인:

```bash
$ ls -l /tmp/cats4
total 8
-rw-r--r-- ...     0 Apr 12 16:46 _SUCCESS
-rw-r--r-- ... 49 Apr 12 16:46 part-00000-...-c000.csv

$ cat /tmp/cats4/part*
cuttie;2;female;6
mono;3;male;9
fuzzy;1;female;4
```

참고: 출력에 두 가지 유형의 파일이 있습니다:
- `_SUCCESS` 파일: 쓰기 작업이 성공했음을 나타냅니다
- `part-*` 파일: 단일 파티션의 출력을 나타냅니다

**헤더 행 포함**:

```python
>>> cats4.write.csv("file:///tmp/cats48", sep=';', header='true')

$ cat /tmp/cats48/part*
name;age;gender;weight    <- DataFrame의 헤더
cuttie;2;female;6
mono;3;male;9
fuzzy;1;female;4
```

---

## JSON 파일 읽기 및 쓰기 (Reading and Writing JSON Files)

JavaScript Object Notation(JSON)은 사람이 읽고 쓰기 쉬운 경량 텍스트 기반 데이터 교환 형식입니다. JSON 객체는 중괄호로 둘러싸인 (키, 값) 쌍 집합으로 구성됩니다:

```json
{
    "first_name" : "John",
    "last_name" : "Smith",
    "age" : 23,
    "gender" : "Male",
    "cars": [ "Ford", "BMW", "Fiat" ]    <- 배열 값
}
```

### JSON 파일 읽기 (Reading JSON Files)

`DataFrameReader.json()` 메서드로 JSON 데이터를 읽습니다:

```python
$ cat $SPARK_HOME/examples/src/main/resources/employees.json
{"name":"Michael", "salary":3000}
{"name":"Andy", "salary":4500}
{"name":"Justin", "salary":3500}
{"name":"Berta", "salary":4000}

>>> data_path = 'examples/src/main/resources/employees.json'
>>> df = spark.read.json(data_path)
>>> df.show()
+-------+------+
|   name|salary|
+-------+------+
|Michael|  3000|
|   Andy|  4500|
| Justin|  3500|
|  Berta|  4000|
+-------+------+

>>> df.printSchema()
root
 |-- name: string (nullable = true)
 |-- salary: long (nullable = true)

>>> df.count()
4
```

`load()` 메서드로 여러 JSON 파일 읽기:

```python
>>> df2 = spark.read.format('json').load([data_path, data_path])
>>> df2.count()
8    # data_path가 두 번 로드됨
```

### JSON 파일 쓰기 (Writing JSON Files)

`DataFrameWriter.json()` 메서드를 사용합니다:

```python
json(path, mode=None, compression=None, dateFormat=None, timestampFormat=None)

Parameters:
    path – Hadoop 지원 파일시스템의 경로
    mode – "append", "overwrite", "ignore", "error" 중 하나
    compression – 파일에 저장할 때 사용할 압축 코덱
    dateFormat – 날짜 형식을 나타내는 문자열 설정
    timestampFormat – 타임스탬프 형식을 나타내는 문자열 설정
```

DataFrame 생성 및 JSON으로 쓰기:

```python
>>> data = [("name", "alex"), ("gender", "male"), ("state", "CA")]
>>> df = spark.createDataFrame(data, ['key', 'value'])
>>> df.show()
+------+-----+
|   key|value|
+------+-----+
|  name| alex|
|gender| male|
| state|   CA|
+------+-----+

>>> df.write.json('/tmp/data')

$ cat /tmp/data/part*
{"key":"name","value":"alex"}
{"key":"gender","value":"male"}
{"key":"state","value":"CA"}
```

단일 파일 출력을 원하면 DataFrame을 단일 파티션으로 만든 후 쓰기:

```python
>>> df.repartition(1).write.json('/tmp/data')
```

---

## Amazon S3에서 읽기 및 쓰기 (Reading from and Writing to Amazon S3)

Amazon Simple Storage Service(S3)는 Amazon Web Services(AWS)가 제공하는 객체 스토리지 서비스입니다. S3 객체는 URL 식별자를 사용하여 인터넷 프로토콜을 통해 액세스되는 웹 객체로 취급됩니다.

**S3 URL 형식**:
```
http://s3.<region>.amazonaws.com/<bucket>/<key>
```

예:
```
http://s3.us-east-1.amazonaws.com/project-dev/dna/sample123.vcf
```
여기서 `project-dev`는 버킷 이름이고 `dna/sample123.vcf`는 키입니다.

**S3 URI 스키마**:

| 스키마 | 설명 |
|--------|------|
| `s3n` | S3 Native FileSystem 사용. S3에서 일반 파일을 읽고 쓰기 위한 네이티브 파일시스템 |
| `s3a` | S3A Filesystem 사용. s3n의 후속 버전으로 더 큰 파일과 더 높은 성능 제공 (최대 5TB) |
| `s3` | S3 Block FileSystem 사용. S3 위에 블록 기반 오버레이 |

**s3, s3n, s3a의 차이점**:
- `s3`는 Amazon S3 위의 블록 기반 오버레이
- `s3n/s3a`는 객체 기반
- `s3n`은 최대 5GB 객체 지원
- `s3a`는 최대 5TB 객체 지원 및 더 나은 성능 (멀티파트 업로드 사용)

### AWS 인증

**명령줄에서 액세스 키 및 시크릿 키 내보내기**:

```bash
export AWS_ACCESS_KEY_ID="AKIAI74O5KPLUQGVOJWQ"
export AWS_SECRET_ACCESS_KEY="LmuKE7afdasdfxK2vj1nfA0Bp"
```

**SparkContext 객체를 사용하여 자격 증명 설정**:

```python
# spark: SparkSession
sc = spark.sparkContext
sc._jsc.hadoopConfiguration() \
    .set("fs.s3.awsAccessKeyId", "AKIAI74O5KPLUQGVOJWQ")
sc._jsc.hadoopConfiguration() \
    .set("fs.s3.awsSecretAccessKey", "LmuKE7afdasdfxK2vj1nfA0Bp")
```

### Amazon S3에서 읽기 (Reading from Amazon S3)

S3 객체를 로드하고 DataFrame 생성:

```python
>>> s3_object_path = "s3n://caselog-dev/tmp/csv_file_10_rows.csv"
>>> df = spark.read.text(s3_object_path)
>>> df.show()
+-------+
|  value|
+-------+
|0,a,0.0|
|1,b,1.1|
|2,c,2.2|
|   3,d,|
| 4,,4.4|
| ,f,5.5|
|     ,,|
|7,h,7.7|
|8,i,8.8|
|9,j,9.9|
+-------+

>>> df.printSchema()
root
 |-- value: string (nullable = true)
```

### Amazon S3에 쓰기 (Writing to Amazon S3)

DataFrame 생성 후 S3에 저장:

```python
>>> pairs_data = [("alex", 4), ("alex", 8),
...               ("rafa", 3), ("rafa", 6)]
>>> df = spark.createDataFrame(pairs_data, ['name', 'number'])
>>> df.show()
+----+------+
|name|number|
+----+------+
|alex|     4|
|alex|     8|
|rafa|     3|
|rafa|     6|
+----+------+

# Amazon S3에 저장
>>> df.write \
...     .format("csv") \
...     .mode("overwrite") \
...     .save("s3n://caselog-dev/output/pairs")

# 생성된 파일:
# https://s3.amazonaws.com/caselog-dev/output/pairs/_SUCCESS
# https://s3.amazonaws.com/caselog-dev/output/pairs/part-00000-...-c000.csv
# https://s3.amazonaws.com/caselog-dev/output/pairs/part-00001-...-c000.csv
```

S3 객체를 텍스트로 다시 읽기:

```python
>>> s3_object_path = "s3n://caselog-dev/output/pairs"
>>> df = spark.read.text(s3_object_path)
>>> df.show()
+------+
| value|
+------+
|alex,4|
|alex,8|
|rafa,3|
|rafa,6|
+------+
```

S3 객체를 CSV로 읽기:

```python
>>> df2 = spark.read.format("csv").load(s3_object_path)
>>> df2.show()
+----+---+
| _c0|_c1|     <- 기본 열 이름
+----+---+
|alex|  4|
|alex|  8|
|rafa|  3|
|rafa|  6|
+----+---+
```

---

## Hadoop 파일 읽기 및 쓰기 (Reading and Writing Hadoop Files)

Hadoop은 분산 컴퓨팅 환경에서 매우 큰 데이터 세트의 처리 및 저장을 지원하는 오픈 소스 MapReduce 프로그래밍 프레임워크입니다. 단일 서버에서 수천 대의 머신으로 확장하도록 설계되었습니다.

**Hadoop 프로젝트 모듈**:

| 모듈 | 설명 |
|------|------|
| **Hadoop Common** | 다른 Hadoop 모듈을 지원하는 공통 유틸리티 |
| **HDFS** | 애플리케이션 데이터에 대한 고처리량 액세스를 제공하는 분산 파일시스템 |
| **Hadoop YARN** | 작업 스케줄링 및 클러스터 리소스 관리를 위한 프레임워크 |
| **Hadoop MapReduce** | 대규모 데이터 세트의 병렬 처리를 위한 YARN 기반 시스템 |

### Hadoop 텍스트 파일 읽기 (Reading Hadoop Text Files)

먼저 HDFS에 텍스트 파일을 생성합니다:

```bash
$ cat /book/code/chap07/name_age_salary.csv
alex,60,18000
adel,40,45000
adel,50,77000
jane,40,52000
jane,60,81000
alex,50,62000
mary,50,92000
mary,60,63000
mary,40,55000
mary,40,55000

# HDFS에 디렉토리 생성
$ hdfs dfs -mkdir /test

# HDFS에 파일 복사
$ hdfs dfs -put /book/code/chap07/name_age_salary.csv /test/

# 파일 내용 확인
$ hdfs dfs -cat /test/name_age_salary.csv
alex,60,18000
adel,40,45000
...
```

**HDFS URI 형식**:
```
hdfs://<server>:<port>/<directories>/<filename>
```
여기서 `<server>`는 NameNode의 호스트 이름이고 `<port>`는 NameNode의 포트 번호입니다.

HDFS 파일을 읽고 DataFrame 생성:

```python
>>> uri = 'hdfs://localhost:9000/test/name_age_salary.csv'
>>> df = spark.read.csv(uri)
>>> df.show()
+----+---+-----+
| _c0|_c1|  _c2|     <- 기본 열 이름
+----+---+-----+
|alex| 60|18000|
|adel| 40|45000|
|adel| 50|77000|
|jane| 40|52000|
|jane| 60|81000|
|alex| 50|62000|
|mary| 50|92000|
|mary| 60|63000|
|mary| 40|55000|
|mary| 40|55000|
+----+---+-----+

>>> df.printSchema()
root
 |-- _c0: string (nullable = true)
 |-- _c1: string (nullable = true)
 |-- _c2: string (nullable = true)
```

**명시적 스키마 적용**:

```python
>>> from pyspark.sql.types import StructType, StructField
>>> from pyspark.sql.types import StringType, IntegerType

>>> empSchema = StructType([
...     StructField("name", StringType(), True),
...     StructField("age", IntegerType(), True),
...     StructField("salary", StringType(), True)
... ])

>>> uri = 'hdfs://localhost:9000/test/name_age_salary.csv'
>>> df2 = spark.read.csv(uri, schema=empSchema)
>>> df2.show()
+----+---+------+
|name|age|salary|    <- 명시적 열 이름
+----+---+------+
|alex| 60| 18000|
|adel| 40| 45000|
...
+----+---+------+

>>> df2.printSchema()
root
 |-- name: string (nullable = true)
 |-- age: integer (nullable = true)
 |-- salary: string (nullable = true)
```

**HDFS 파일에서 RDD[String] 생성**:

```python
>>> rdd = spark.sparkContext.textFile(uri)
>>> rdd.collect()
[
  'alex,60,18000',
  'adel,40,45000',
  'adel,50,77000',
  'jane,40,52000',
  'jane,60,81000',
  'alex,50,62000',
  'mary,50,92000',
  'mary,60,63000',
  'mary,40,55000',
  'mary,40,55000'
]
```

### Hadoop 텍스트 파일 쓰기 (Writing Hadoop Text Files)

**RDD를 HDFS 파일로 저장**:

```python
>>> pairs = [('alex', 2), ('alex', 3),
...          ('jane', 5), ('jane', 6)]
>>> rdd = spark.sparkContext.parallelize(pairs)
>>> rdd.collect()
[('alex', 2), ('alex', 3), ('jane', 5), ('jane', 6)]

>>> rdd.saveAsTextFile("hdfs://localhost:9000/test/pairs")
```

`RDD.saveAsTextFile(path)` 메서드는 데이터 세트의 요소를 로컬 파일시스템, HDFS 또는 기타 Hadoop 지원 파일시스템의 지정된 디렉토리에 텍스트 파일(또는 텍스트 파일 세트)로 씁니다.

HDFS에서 생성된 파일 확인:

```bash
$ hdfs dfs -ls hdfs://localhost:9000/test/pairs
Found 9 items
-rw-r--r-- ... 0 ... hdfs://localhost:9000/test/pairs/_SUCCESS
-rw-r--r-- ... 0 ... hdfs://localhost:9000/test/pairs/part-00000
-rw-r--r-- ... 12 ... hdfs://localhost:9000/test/pairs/part-00001
...
-rw-r--r-- ... 12 ... hdfs://localhost:9000/test/pairs/part-00007

$ hdfs dfs -cat hdfs://localhost:9000/test/pairs/part*
(alex, 2)
(alex, 3)
(jane, 5)
(jane, 6)
```

8개의 `part-*` 파일이 있는 이유는 소스 RDD가 8개의 파티션을 가지고 있었기 때문입니다:

```python
>>> rdd.getNumPartitions()
8
```

**단일 part-* 파일 생성**:

```python
>>> rdd_single = spark.sparkContext.parallelize(pairs, 1)  # 1개 파티션
>>> rdd_single.getNumPartitions()
1
>>> rdd_single.saveAsTextFile("hdfs://localhost:9000/test/pairs_single")

$ hdfs dfs -ls hdfs://localhost:9000/test/pairs_single
Found 2 items
-rw-r--r-- 0 hdfs://localhost:9000/test/pairs_single/_SUCCESS
-rw-r--r-- 48 hdfs://localhost:9000/test/pairs_single/part-00000
```

**DataFrame을 HDFS에 저장**:

```python
>>> pairs = [('alex', 2), ('alex', 3),
...          ('jane', 5), ('jane', 6)]
>>> pairsDF = spark.createDataFrame(pairs)
>>> pairsDF.show()
+----+---+
|  _1| _2|
+----+---+
|alex|  2|
|alex|  3|
|jane|  5|
|jane|  6|
+----+---+

>>> pairsDF.write.csv("hdfs://localhost:9000/test/pairs_df")

$ hdfs dfs -cat hdfs://localhost:9000/test/pairs_df/part*
alex,2
alex,3
jane,5
jane,6
```

---

## 요약 (Summary)

이 장에서는 Spark가 외부 데이터 소스와 상호작용하는 방법을 살펴보았습니다:

| 데이터 소스 | 읽기 방법 | 쓰기 방법 |
|-------------|-----------|-----------|
| **관계형 DB (JDBC)** | `spark.read.format("jdbc")` | `df.write.format("jdbc")` |
| **텍스트 파일** | `spark.sparkContext.textFile()` | `rdd.saveAsTextFile()` |
| **CSV 파일** | `spark.read.csv()` | `df.write.csv()` |
| **JSON 파일** | `spark.read.json()` | `df.write.json()` |
| **Amazon S3** | `spark.read.text("s3n://...")` | `df.write.save("s3n://...")` |
| **HDFS** | `spark.read.csv("hdfs://...")` | `df.write.csv("hdfs://...")` |

**주요 클래스**:
- `pyspark.sql.DataFrameReader`: 외부 저장소에서 DataFrame으로 데이터 읽기
- `pyspark.sql.DataFrameWriter`: DataFrame을 외부 저장소에 쓰기

**쓰기 모드**:
- `append`: 기존 데이터에 추가
- `overwrite`: 기존 데이터 덮어쓰기
- `ignore`: 데이터가 이미 존재하면 무시
- `error`: 데이터가 이미 존재하면 예외 발생 (기본값)
