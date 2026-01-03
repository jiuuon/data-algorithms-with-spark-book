# Chapter 3: 매퍼 변환 (Mapper Transformations)

이 장에서는 간단한 작동 예제를 통해 가장 일반적인 Spark 매퍼 변환을 소개합니다. 변환에 대한 명확한 이해 없이는 데이터 문제를 해결하기 위해 적절하고 의미 있는 방식으로 사용하기 어렵습니다. RDD 데이터 추상화의 맥락에서 매퍼 변환을 살펴볼 것입니다.

매퍼는 소스 RDD의 모든 요소를 처리하고 대상 RDD를 생성하는 데 사용되는 함수입니다. 예를 들어, 매퍼는 String 레코드를 튜플, (key, value) 쌍 또는 원하는 출력으로 변환할 수 있습니다. 비공식적으로, 매퍼는 소스 RDD[V]를 대상 RDD[T]로 변환한다고 말할 수 있습니다. 여기서 V와 T는 각각 소스 및 대상 RDD의 데이터 타입입니다.

DataFrame에도 매퍼 변환을 적용할 수 있습니다. DataFrame 함수(`select()` 및 UDF 사용)를 모든 행에 적용하거나 DataFrame(행과 열의 테이블)을 RDD로 변환한 다음 Spark의 매퍼 변환을 사용합니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 데이터 추상화와 매퍼 (Data Abstractions and Mappers)

Spark에는 많은 변환과 액션이 있지만, 이 장은 Spark 애플리케이션 구축에 가장 자주 사용되는 것들을 설명하는 데 전념합니다. Spark의 간단하고 강력한 매퍼 변환을 통해 간단한 방식으로 ETL 작업을 수행할 수 있습니다.

RDD는 비정형 및 반정형 데이터에 적합한 Spark의 중요한 데이터 추상화입니다: 병렬로 작동할 수 있는 요소의 불변, 파티션된 컬렉션입니다. RDD는 Spark의 다른 주요 데이터 추상화인 DataFrame보다 낮은 수준의 API입니다.

*그림 3-1. Spark의 데이터 추상화*

```
DataFrame (고수준)
    ↓ 변환
RDD (저수준)
```

**표 3-1. 매퍼 변환**

| 변환 | 관계 유형 | 설명 |
|------|----------|------|
| `map(f)` | 1-to-1 | 이 RDD의 각 요소에 함수(f())를 적용하여 새 RDD를 반환. 소스와 대상 RDD는 동일한 수의 요소를 가짐 |
| `mapValues(f)` | 1-to-1 | 키를 변경하지 않고 (key, value) 쌍 RDD의 각 값을 map(f) 함수를 통해 전달. 원래 RDD의 파티셔닝도 유지 |
| `flatMap(f)` | 1-to-many | 먼저 이 RDD의 모든 요소에 함수(f())를 적용한 다음 결과를 평탄화하여 새 RDD를 반환. 소스와 대상 RDD의 요소 수가 다를 수 있음 |
| `flatMapValues(f)` | 1-to-many | 키를 변경하지 않고 (key, value) 쌍 RDD의 각 값을 flatMap(f) 함수를 통해 전달. 원래 RDD의 파티셔닝도 유지 |
| `mapPartitions(f)` | Many-to-1 | 소스 RDD의 각 파티션에 함수(f())를 적용하여 새 RDD를 반환. 소스 RDD의 각 파티션(수백, 수천 또는 수백만 개의 요소)을 대상 RDD의 단일 요소로 변환 |

---

## 변환이란 무엇인가? (What Are Transformations?)

변환은 "형태나 모양의 철저하거나 극적인 변화"로 정의됩니다. 이는 데이터를 한 형태에서 다른 형태로 변환하는 Spark 변환의 의미와 정확히 일치합니다.

예를 들어, `map()` 변환은 영화 정보 레코드(String 객체로 `<user_id><,><user_name><,><movie_name><,><movie_id><,><rating><,><timestamp><,><director><,>...`)를 (user_id, movie_id, rating) 트리플릿으로 변환할 수 있습니다.

Chapter 1에서 배웠듯이 Spark는 RDD에 대해 두 가지 유형의 작업을 지원합니다: **변환**과 **액션**.

- 대부분의 RDD 변환은 단일 소스 RDD를 받아 단일 대상 RDD를 생성합니다
- 일부 Spark 변환은 여러 대상 RDD를 생성합니다
- 액션은 비RDD 요소(정수, 문자열, 리스트, 튜플, 딕셔너리, 파일과 같은 값)를 생성합니다

### RDD 생성 방법

새 RDD를 생성하는 방법은 최소 세 가지가 있습니다:

1. **데이터 파일에서 생성**: `SparkContext.textFile()` 또는 `SparkSession.spark.read.text()`를 사용하여 Amazon S3, HDFS, Linux 파일시스템 및 기타 많은 데이터 소스에서 데이터 파일을 읽을 수 있습니다.

2. **컬렉션에서 생성**: `SparkContext.parallelize()`를 사용하여 리스트 데이터 구조(예: 숫자 리스트, 문자열 리스트 또는 쌍 리스트)에서 생성할 수 있습니다.

3. **변환 적용**: 소스 RDD가 주어지면 `filter()` 또는 `map()`과 같은 변환을 적용하여 새 RDD를 생성할 수 있습니다.

*그림 3-2. RDD 생성의 다양한 옵션*

```python
# parallelize: 컬렉션 --> RDD[T]
# T는 컬렉션 요소의 타입

# textFile: 파일 --> RDD[String]
# 텍스트 파일 읽기는 항상 RDD[String] 생성
```

변환(예: `map()` 또는 `filter()`)은 소스 RDD(요소 타입 U)에서 새 RDD(대상 RDD, 요소 타입 V)를 생성합니다:

```python
transformation: RDD[U] --> RDD[V]
# U: 소스 RDD 요소의 데이터 타입
# V: 대상 RDD 요소의 데이터 타입
```

액션(예: `collectAsMap()` 또는 `count()`)은 소스 RDD에서 정수, 문자열, 리스트, 파일 또는 딕셔너리와 같은 실체적인 결과(비RDD)를 생성합니다:

```python
action: RDD[U] --> non-RDD
```

*그림 3-3. Spark 변환과 액션*

그림 3-3 설명:

**변환 1**: `textFile()`로 입력 읽기
```python
input_path = "sample_5_records.txt"
rdd0 = spark.sparkContext.textFile(input_path)
# rdd0은 RDD[String]
```

**변환 2**: `map()`으로 (key, value) 쌍 생성
```python
def create_pair(record):
    tokens = record.split(",")
    return (tokens[0], int(tokens[1]))
#end-def

rdd1 = rdd0.map(create_pair)
# rdd1은 RDD[(String, Integer)]
```

**변환 3**: 값 더블링
```python
rdd2 = rdd1.map(lambda x: (x[0], x[1]+x[1]))
# 또는
rdd2 = rdd1.mapValues(lambda v: v+v)
```

**변환 4**: `reduceByKey()`로 동일 키의 값 합산
```python
rdd3 = rdd1.reduceByKey(lambda x, y: x+y)
```

**액션들**:
```python
rdd2_count = rdd2.count()  # 액션 1: 요소 수
rdd3_count = rdd3.count()  # 액션 2: 요소 수
rdd3.saveAsText("/tmp/rdd3_output")  # 액션 3: 파일 저장
```

### 지연 변환 (Lazy Transformations)

Spark 애플리케이션을 실행할 때 Spark는 DAG(Directed Acyclic Graph)를 생성합니다. Spark 변환은 지연 평가되므로 `collect()` 또는 `count()`와 같은 액션이 트리거될 때까지 DAG 실행이 시작되지 않습니다.

이는 Spark 엔진이 개별 변환과 액션만 보는 것이 아니라 DAG 전체를 본 후 최적화 결정을 내릴 수 있음을 의미합니다. 예를 들어, 10개의 RDD를 생성하는 Spark 프로그램을 작성할 수 있지만 그 중 3개는 사용되지 않습니다(도달 불가능한 RDD). Spark 엔진은 이 3개의 RDD를 계산할 필요가 없으며, 그렇게 함으로써 총 실행 시간을 줄입니다.

*그림 3-5. Spark의 DAG*

> **참고**: 모든 SparkContext는 웹 UI를 시작합니다(기본적으로 포트 4040에서). `http://<master>:4040`에서 DAG를 볼 수 있습니다.

지연 평가의 이점:
- 트랜잭션의 관리 용이성 증가
- Spark 엔진이 다양한 최적화 수행 가능
- 복잡성 감소, 계산 절약, 속도 증가
- 계보 그래프(DAG)로 내결함성 달성

---

## map() 변환 (The map() Transformation)

`map()` 변환은 Spark 및 MapReduce 패러다임에서 가장 일반적인 변환입니다. 이 변환은 RDD와 DataFrame에 적용할 수 있습니다.

### RDD 매퍼

`RDD.map()`의 목표는 소스 RDD[V]의 모든 요소를 함수 f()를 적용하여 대상 RDD[T]의 매핑된 요소로 변환하는 것입니다:

```python
pyspark.RDD.map (Python 메서드)
map(f, preservesPartitioning=False)

f: V --> T
map: RDD[V] --> RDD[T]
```

이것은 **1대1 변환**입니다: 소스 RDD에 N개의 요소가 있으면 결과/대상 RDD에도 정확히 N개의 요소가 있습니다.

`map()` 변환은 순차 함수가 아닙니다. 소스 RDD는 P개의 파티션으로 분할되며, 이 파티션들은 독립적으로 동시에 처리됩니다. 예를 들어, 소스 RDD에 400억 개의 요소가 있고 P = 20,000이면 각 파티션은 약 200만 개의 요소를 가집니다. 사용 가능한 매퍼 수가 80개이면 80개의 파티션이 동시에 독립적으로 매핑될 수 있습니다.

*그림 3-6. map() 변환*

```
소스 RDD[V]: [V1, V2, V3, V4, V5]
    ↓ map(f)
대상 RDD[T]: [f(V1), f(V2), f(V3), f(V4), f(V5)]
```

### map() 예제

```python
>>> # 간단한 매퍼 함수 정의
>>> def mapper_func(x):
...     if (x > 0):
...         return x+5
...     else:
...         return 0
>>> #end-def

>>> # spark: SparkSession
>>> data = [1, -1, -2, 3, 4]
>>> rdd = spark.sparkContext.parallelize(data)
>>> rdd.collect()
[1, -1, -2, 3, 4]

>>> # 람다 표현식 사용
>>> rdd2 = rdd.map(lambda x: mapper_func(x))
>>> rdd2.collect()
[6, 0, 0, 8, 9]

>>> # 함수 대신 사용
>>> rdd3 = rdd.map(mapper_func)
>>> rdd3.collect()
[6, 0, 0, 8, 9]

>>> rdd4 = rdd.map(lambda x: (x, mapper_func(x)))
>>> rdd4.collect()
[(1, 6), (-1, 0), (-2, 0), (3, 8), (4, 9)]
>>> rdd4.count()
5
```

### (key, value) 쌍에서 트리플릿으로 변환

```python
>>> pairs = [('a', 2), ('b', -1), ('d', -2), ('e', 3)]
>>> rdd = spark.sparkContext.parallelize(pairs)
>>> rdd.collect()
[('a', 2), ('b', -1), ('d', -2), ('e', 3)]

>>> rdd2 = rdd.map(lambda x: (x[0], x[1], x[1]+100))
>>> rdd2.collect()
[
  ('a', 2, 102),
  ('b', -1, 99),
  ('d', -2, 98),
  ('e', 3, 103)
]
```

### String에서 (key, value) 쌍 생성

```python
>>> def create_key_value(string):
...     tokens = string.split(",")
...     return (tokens[0], (tokens[1], tokens[2]))
>>>
>>> strings = ['a,10,11', 'b,8,19', 'c,20,21', 'c,2,8']
>>> rdd = spark.sparkContext.parallelize(strings)
>>> pairs = rdd.map(create_key_value)
>>> pairs.collect()
[
  ('a', ('10', '11')),
  ('b', ('8', '19')),
  ('c', ('20', '21')),
  ('c', ('2', '8'))
]
```

### 사용자 정의 매퍼 함수

샘플 데이터셋 형식:
```
<id><,><name><,><age><,><number-of-friends>
```

데이터:
```
$ cat /tmp/users.txt
1,Alex,30,124
2,Bert,32,234
3,Curt,28,312
4,Don,32,180
5,Mary,30,100
6,Jane,28,212
7,Joe,28,128
8,Al,40,600
```

각 연령 카테고리에 대한 평균 친구 수 계산:

```python
# record=<id><,><name><,><age><,><number-of-friends>
# 레코드를 파싱하고 (age, number_of_friends) 쌍을 반환
def parse_record(record):
    tokens = record.split(",")
    age = int(tokens[2])
    number_of_friends = int(tokens[3])
    return (age, number_of_friends)
#end-def

users_path = '/tmp/users.txt'
users = spark.sparkContext.textFile(users_path)
pairs = users.map(parse_record)
# pairs: (30, 124), (32, 234), (28, 312), (32, 180),
#        (30, 100), (28, 212), (28, 128), (40, 600)

# 연령별 합계와 개수 구하기
totals_by_age = pairs \
    .mapValues(lambda x: (x, 1)) \
    .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1]))

# 결과:
# (30, (224, 2))
# (32, (414, 2))
# (28, (652, 3))
# (40, (600, 1))

# 평균 계산
averages_by_age = totals_by_age.mapValues(lambda x: float(x[0]) / float(x[1]))
averages_by_age.collect()
# (30, 112), (32, 207), (28, 217), (40, 600)
```

### DataFrame 매퍼

Spark의 DataFrame에는 `map()` 함수가 없지만 여러 방법으로 `map()` 동등 기능을 달성할 수 있습니다: `DataFrame.withColumn()`으로 새 열을 추가하고 `DataFrame.drop()`으로 기존 열을 삭제할 수 있습니다.

```python
tuples3 = [ ('alex', 440, 'PHD'), ('jane', 420, 'PHD'),
            ('bob', 280, 'MS'), ('betty', 200, 'MS'),
            ('ted', 180, 'BS'), ('mary', 100, 'BS') ]

df = spark.createDataFrame(tuples3, ["name", "amount", "education"])
>>> df.show()
+-----+------+---------+
| name|amount|education|
+-----+------+---------+
| alex|   440|      PHD|
| jane|   420|      PHD|
|  bob|   280|       MS|
|betty|   200|       MS|
|  ted|   180|       BS|
| mary|   100|       BS|
+-----+------+---------+
```

#### 보너스 열 추가 (단일 열 매퍼)

방법 1: RDD로 변환 후 매핑
```python
df2 = df.rdd \
    .map(lambda x: (x["name"], x["amount"], 
                    x["education"], int(x["amount"])/10)) \
    .toDF(["name", "amount", "education", "bonus"])
```

방법 2: `withColumn()` 사용
```python
>>> df4 = df.withColumn("bonus", F.lit(df.amount/10))
>>> df4.show()
+-----+------+---------+-----+
| name|amount|education|bonus|
+-----+------+---------+-----+
| alex|   440|      PHD| 44.0|
| jane|   420|      PHD| 42.0|
|  bob|   280|       MS| 28.0|
|betty|   200|       MS| 20.0|
|  ted|   180|       BS| 18.0|
| mary|   100|       BS| 10.0|
+-----+------+---------+-----+
```

#### 다중 열에 의존하는 보너스 (UDF 사용)

```python
# 보너스 = amount * 30% if education = PHD
# 보너스 = amount * 20% if education = MS
# 보너스 = amount * 10% 기타 모든 경우

def compute_bonus(amount, education):
    if education == "PHD": return int(amount * 0.30)
    if education == "MS": return int(amount * 0.20)
    return int(amount * 0.10)
#end-def

# UDF 등록
>>> from pyspark.sql.functions import udf
>>> from pyspark.sql.types import IntegerType
>>> compute_bonus_udf = udf(lambda amount, education: 
    compute_bonus(amount, education), IntegerType())

# UDF 적용
>>> df5 = df.withColumn("bonus", 
    compute_bonus_udf(df.amount, df.education))
>>> df5.show()
+-----+------+---------+-----+
| name|amount|education|bonus|
+-----+------+---------+-----+
| alex|   440|      PHD|  132|
| jane|   420|      PHD|  126|
|  bob|   280|       MS|   56|
|betty|   200|       MS|   40|
|  ted|   180|       BS|   18|
| mary|   100|       BS|   10|
+-----+------+---------+-----+
```

---

## flatMap() 변환 (The flatMap() Transformation)

`flatMap()` 변환은 소스 RDD의 각 요소에 함수를 적용한 다음 결과를 평탄화하여 새 RDD를 반환합니다. 이것은 **1-to-many 변환**입니다: 소스 RDD의 모든 요소는 대상 RDD의 0, 1, 2 또는 여러 요소로 매핑될 수 있습니다.

`flatMap()`은 소스 RDD[U]를 대상 RDD[V]로 변환합니다(M과 N이 다를 수 있음). `flatMap()`을 사용할 때 소스 RDD의 요소가 반복 가능(예: 항목 리스트)해야 합니다.

```python
pyspark.RDD.flatMap (Python 메서드)
flatMap(f, preservesPartitioning=False)

U: V의 반복 가능한 컬렉션
source RDD: RDD[U]
target RDD: RDD[V]

f: U --> [V]
flatMap: RDD[U] --> RDD[V]
```

*그림 3-7. flatMap() 변환*

```
소스 RDD: ["red fox jumped", "blue sky", "green"]
    ↓ flatMap(lambda x: x.split(" "))
대상 RDD: ["red", "fox", "jumped", "blue", "sky", "green"]
```

### flatMap() 예제

```python
>>> numbers = [1, 2, 3, 4, 5]
>>> rdd = spark.sparkContext.parallelize(numbers)
>>> rdd.collect()
[1, 2, 3, 4, 5]

>>> rdd2 = rdd.flatMap(lambda x: range(1, x))
>>> rdd2.collect()
[1, 1, 2, 1, 2, 3, 1, 2, 3, 4]

>>> rdd3 = rdd.flatMap(lambda x: [(x, x+1), (x+1, x)])
>>> rdd3.collect()
[
  (1, 2), (2, 1),
  (2, 3), (3, 2),
  (3, 4), (4, 3),
  (4, 5), (5, 4),
  (5, 6), (6, 5)
]
>>> rdd3.count()
10
```

rdd2 생성 방식:
```
Element 1: --maps--> range(1, 1) --flattens--> []
           --> 비어 있으므로 삭제됨

Element 2: --maps--> range(1, 2) --flattens--> [1]
           --> 하나의 요소 1로 매핑

Element 3: --maps--> range(1, 3) --flattens--> [1, 2]
           --> 두 개의 요소 1, 2로 매핑

Element 4: --maps--> range(1, 4) --flattens--> [1, 2, 3]
           --> 세 개의 요소 1, 2, 3으로 매핑

Element 5: --maps--> range(1, 5) --flattens--> [1, 2, 3, 4]
           --> 네 개의 요소 1, 2, 3, 4로 매핑
```

### 0개 이상의 요소 반환

```python
>>> words = ["a", "red", "of", "fox", "jumped"]
>>> rdd = spark.sparkContext.parallelize(words)
>>> rdd.count()
5

>>> def my_flatmap_func(x):
...     if len(x) < 3:
...         return []  # 빈 리스트는 삭제됨
...     else:
...         return [x, x, x]  # 3개 대상 요소로 매핑
...
>>> flattened = rdd.flatMap(my_flatmap_func)
>>> flattened.count()
9
>>> flattened.collect()
['red', 'red', 'red', 'fox', 'fox', 'fox', 'jumped', 'jumped', 'jumped']
```

### map() vs flatMap() 비교

```python
def to_list(x): return [x, x+x, x*x]

# map(): 평탄화하지 않음
rdd1 = spark.sparkContext.parallelize([3,4,5]).map(to_list)
rdd1.collect()
# [[3, 6, 9], [4, 8, 16], [5, 10, 25]]
rdd1.count()
# 3

# flatMap(): 평탄화함
rdd2 = spark.sparkContext.parallelize([3,4,5]).flatMap(to_list)
rdd2.collect()
# [3, 6, 9, 4, 8, 16, 5, 10, 25]
rdd2.count()
# 9
```

*그림 3-9. map()과 flatMap()의 차이*

```
map(f):     [a, b, c] → [f(a), f(b), f(c)]      # 1-to-1
flatMap(f): [a, b, c] → [f(a)₁, f(a)₂, f(b)₁, f(c)₁, f(c)₂, f(c)₃]  # 1-to-many, 평탄화
```

### DataFrame에 flatMap() 적용 (explode)

PySpark의 DataFrame에는 `flatMap()` 변환이 없지만 `pyspark.sql.functions.explode(col)` 함수를 사용하여 열을 평탄화할 수 있습니다:

```python
some_data = [
    ('alex', ['Java','Scala', 'Python']),
    ('jane', ['Cobol','Snobol']),
    ('bob', ['C++']),
    ('ted', []),
    ('max', [])
]

>>> df = spark.createDataFrame(
    data=some_data, schema = ['name', 'known_languages'])

>>> df.show(truncate=False)
+----+----------------------+
|name|known_languages       |
+----+----------------------+
|alex|[Java, Scala, Python] |
|jane|[Cobol, Snobol]       |
|bob |[C++]                 |
|ted |[]                    |
|max |[]                    |
+----+----------------------+

>>> exploded = df.select(df.name, 
    explode(df.known_languages).alias('language'))
>>> exploded.show(truncate=False)
+----+--------+
|name|language|
+----+--------+
|alex|Java    |
|alex|Scala   |
|alex|Python  |
|jane|Cobol   |
|jane|Snobol  |
|bob |C++     |
+----+--------+
```

빈 리스트는 explode 결과에서 삭제됩니다 (ted와 max는 빈 리스트가 연결되어 있으므로 삭제됨).

---

## mapValues() 변환 (The mapValues() Transformation)

`mapValues()` 변환은 페어 RDD(`RDD[(K, V)]`, K는 키, V는 값)에만 적용 가능합니다. `map()` 변환과 달리 전체 RDD 요소가 아닌 **값에만 작동**하며 키는 변경되지 않습니다.

```python
pyspark.RDD.mapValues (Python 메서드)
mapValues(f)

f: V --> U
mapValues: RDD[(K, V)] --> RDD[(K, f(V))]
```

`mapValues()` 변환은 키를 변경하지 않고 페어 RDD의 각 값을 `map()` 함수를 통해 전달합니다. 이는 원래 RDD의 파티셔닝도 유지합니다.

```python
>>> pairs = [
    ("A", []), ("Z", [40]),
    ("C", [10, 20, 30]), ("D", [60, 70])
  ]
>>> rdd = spark.sparkContext.parallelize(pairs)
>>> rdd.collect()
[('A', []), ('Z', [40]), ('C', [10, 20, 30]), ('D', [60, 70])]

>>> def f(x):
...     if len(x) == 0: return 0
...     else: return len(x)+1
...
>>> rdd2 = rdd.mapValues(f)
>>> rdd2.collect()
[('A', 0), ('Z', 2), ('C', 4), ('D', 3)]
```

*그림 3-10. mapValues() 변환*

```
소스: [('A', []), ('Z', [40]), ('C', [10,20,30]), ('D', [60,70])]
    ↓ mapValues(f)  # f(x) = 0 if empty else len(x)+1
대상: [('A', 0), ('Z', 2), ('C', 4), ('D', 3)]
```

---

## flatMapValues() 변환 (The flatMapValues() Transformation)

`flatMapValues()` 변환은 `flatMap()`과 `mapValues()`의 조합입니다. `mapValues()`와 유사하지만 `map()` 함수 대신 `flatMap()` 함수를 `RDD[(K, V)]`의 값에 대해 실행합니다.

```python
>>> rdd = spark.sparkContext.parallelize([
    ('S', []),      # 빈 값 - 삭제됨
    ('Z', [7]),
    ('A', [1, 2, 3]),
    ('B', [4, 5])
])

>>> # 함수가 전체 값에 적용되고 결과가 평탄화됨
>>> rdd2 = rdd.flatMapValues(lambda v: [i*3 for i in v])
>>> rdd2.collect()
[('Z', 21),
 ('A', 3), ('A', 6), ('A', 9),
 ('B', 12), ('B', 15)]
```

키 S는 값이 빈 리스트이므로 삭제됩니다.

또 다른 예제:
```python
>>> rdd = spark.sparkContext.parallelize([
    ("A", ["x", "y", "z"]),
    ("B", ["p", "r"]),
    ("C", ["q"]),
    ("D", [])
])

>>> def f(x): return x
>>> rdd2 = rdd.flatMapValues(f)
>>> rdd2.collect()
[
  ('A', 'x'), ('A', 'y'), ('A', 'z'),
  ('B', 'p'), ('B', 'r'),
  ('C', 'q')
]
# 키 D는 값이 빈 리스트이므로 출력되지 않음
```

---

## mapPartitions() 변환 (The mapPartitions() Transformation)

`mapPartitions()`는 요소 대신 **단일 파티션**을 한 번에 처리하는 강력한 분산 매퍼 변환입니다. 소스 RDD의 각 파티션을 대상 RDD의 단일 요소로 요약하는 **요약 디자인 패턴**을 구현합니다.

```python
mapPartitions(f, preservesPartitioning=False)
# 이 RDD의 각 파티션에 함수 f()를 적용하여 새 RDD를 반환합니다.
# 소스 RDD에 N개의 파티션이 있으면 함수가 N번 호출됩니다(독립적으로 동시에).
```

*그림 3-11. mapPartitions() 변환*

```
소스 RDD: N개 파티션 (각 파티션에 수천~수백만 개 요소)
    ↓ mapPartitions(f)
대상 RDD: N개 요소 (각 파티션이 단일 요소로 요약됨)
```

### 예제: (minimum, maximum, count) 찾기

100,000,000,000개의 요소가 있는 소스 RDD[Integer]가 10,000개의 파티션으로 분할되어 있다고 가정합니다. 각 파티션은 약 10,000,000개의 요소를 가집니다.

```python
T = (int, int, int) = (minimum, maximum, count)
```

```python
def find_min_max_count(single_partition_iterator):
    first_time = True
    for n in single_partition_iterator:
        if (first_time):
            minimum = n
            maximum = n
            count = 1
            first_time = False
        else:
            maximum = max(n, maximum)
            minimum = min(n, minimum)
            count += 1
    #end-for
    return [(minimum, maximum, count)]
#end-def

integers = [1, 2, 3, 1, 2, 3, 70, 4, 3, 2, 1]
source_rdd = spark.sparkContext.parallelize(integers)
min_max_count_rdd = source_rdd.mapPartitions(find_min_max_count)

min_max_count_list = min_max_count_rdd.collect()
# 최종 값 계산:
minimum = min(min_max_count_list)[0]
maximum = max(min_max_count_list)[1]
count = sum(min_max_count_list)[2]
```

### mapPartitions() 사용 시기

- 각 파티션에서 압축되거나 최소한의 정보를 추출하려고 할 때
- 데이터셋에서 최소값과 최대값 또는 상위 10개 값 찾기
- 무거운 초기화(예: 데이터베이스 연결 생성)가 필요할 때

```python
def func(partition):
    # 파티션당 무거운 연결 객체 생성
    connection = <파티션당 db 연결 생성>
    
    data_structures = <데이터 구조 생성 및 초기화>
    
    for rdd_element in partition:
        # connection과 rdd_element를 사용하여 쿼리 실행
        # data_structures 업데이트
    #end-for
    
    connection.close()  # db 연결 닫기
    
    u = <data_structures에서 타입 U 객체 준비>
    return u
#end-def
```

### 빈 파티션 처리 (Handling Empty Partitions)

빈 파티션은 다양한 이유로 발생할 수 있습니다. 빈 파티션을 무시할 수 없으며 적절히 처리해야 합니다.

```python
>>> numbers = [1, 2, 3, 4, 5]
>>> rdd = sc.parallelize(numbers, 7)  # 7개 파티션 강제 생성
>>> rdd.getNumPartitions()
7

>>> def debug_partition(iterator):
...     print("elements = ", list(iterator))
>>> rdd.foreachPartition(debug_partition)
elements = [4]
elements = [3]
elements = [2]
elements = []  # 빈 파티션
elements = []  # 빈 파티션
elements = [5]
elements = [1]
```

빈 파티션 처리 패턴:

```python
def func(iterator):
    try:
        first_element = next(iterator)
        # 파티션이 비어 있지 않음
        # 파티션을 반복/처리하고 적절한 결과 반환
        
    except StopIteration:
        # 파티션이 비어 있음
        # 적절한 결과 반환
#end-def
```

빈 파티션 처리가 포함된 수정된 함수:

```python
def find_min_max_count_revised(single_partition_iterator):
    try:
        first_element = next(single_partition_iterator)
        # 파티션이 비어 있지 않음
        minimum = first_element
        maximum = first_element
        count = 1
        
        for n in single_partition_iterator:
            maximum = max(n, maximum)
            minimum = min(n, minimum)
            count += 1
        #end-for
        return [(minimum, maximum, count)]
        
    except StopIteration:
        # 파티션이 비어 있음
        # 나중에 필터링할 수 있는 값 반환
        return [None]
#end-def

# 빈 파티션 결과 필터링
min_max_count_rdd = source_rdd.mapPartitions(find_min_max_count_revised)
min_max_count_rdd_filtered = min_max_count_rdd.filter(lambda x: x is not None)

# 최종 트리플릿 계산
final_triplet = min_max_count_rdd_filtered.reduce(
    lambda x, y: (min(x[0], y[0]), max(x[1], y[1]), x[2]+y[2]))
print(final_triplet)
# (1, 70, 11)
```

### 이점과 단점

**이점:**

- **낮은 처리 오버헤드**: 매퍼 함수가 RDD 요소별이 아닌 RDD 파티션별로 한 번 적용됨
- **효율적인 로컬 집계**: 파티션 수준에서 필터링 및 집계 수행 가능. 셔플되는 데이터 양을 크게 줄임
- **명시적 필터링 단계 회피**: 파티션 요소 반복 중에 `filter()` 단계를 포함할 수 있어 `map()`/`flatMap()` 작업과 `filter()` 작업을 효과적으로 결합
- **반복적인 무거운 초기화 회피**: 초기화 횟수가 파티션 수로 제한됨. 데이터베이스 연결 초기화와 같은 무거운 초기화에 유용

**단점:**

- 전체 파티션에 함수를 적용하므로 디버깅이 다른 매퍼 변환보다 어려울 수 있음
- `mapPartitions()`를 위한 데이터의 적절한 파티셔닝이 중요함

### DataFrame과 mapPartitions()

DataFrame에서 `mapPartitions()`를 사용하려면 DataFrame을 RDD로 변환한 다음 적용합니다:

```python
>>> df = spark.createDataFrame(tuples3, ["name", "amount", "education"])
>>> my_rdd = df.rdd
>>> result = my_rdd.mapPartitions(my_custom_function)
```

또는 SQL 변환을 사용하여 요약:

```python
df.registerTempTable("my_table")
df2 = spark.sql("select min(col1), max(col1), ... from my_table")
```

그룹별 집계:
```python
>>> df.groupby('group_id').agg({'price': 'min'}).show()
+--------+----------+
|group_id|min(price)|
+--------+----------+
|clothing|        10|
|   fruit|         3|
|  veggie|         7|
+--------+----------+

>>> import pyspark.sql.functions as F
>>> df.groupby('group_id') \
    .agg(F.min("price").alias("minimum"), F.max("price").alias("maximum")) \
    .show()
+--------+-------+-------+
|group_id|minimum|maximum|
+--------+-------+-------+
|clothing|     10|     30|
|   fruit|      3|      5|
|  veggie|      7|      9|
+--------+-------+-------+
```

---

## 요약 (Summary)

요약하면:

- Spark는 데이터를 한 형태에서 다른 형태로 변환하는 데 사용할 수 있는 간단하고 강력한 변환(`map()`, `flatMap()`, `filter()`, `mapPartitions()`)을 제공합니다. Spark 변환을 통해 간단한 방식으로 ETL 작업을 수행할 수 있습니다.

- 데이터가 하나의 요소(예: String)를 다른 요소(예: 튜플, (key, value) 쌍 또는 리스트)로 매핑해야 하는 경우 `map()` 또는 `flatMap()` 변환을 사용할 수 있습니다.

- 많은 데이터를 적은 양의 의미 있는 정보로 요약하려는 경우(요약 디자인 패턴) `mapPartitions()`가 좋은 선택입니다.

- `mapPartitions()` 변환을 사용하면 모든 RDD 요소에 대해서가 아니라 각 파티션에 대해 한 번씩 무거운 초기화(예: 데이터베이스 연결 설정)를 수행할 수 있습니다. 이는 대규모 데이터셋에서 무거운 초기화를 다룰 때 데이터 분석 성능에 도움이 될 수 있습니다.

- 일부 Spark 변환은 성능에 차이가 있으므로 데이터와 성능 요구 사항에 맞는 방식으로 사용할 변환을 선택해야 합니다. 예를 들어, 데이터 요약의 경우 `mapPartitions()`는 일반적으로 `map()`보다 더 잘 수행되고 확장됩니다.

다음 장에서는 Spark의 리덕션에 초점을 맞출 것입니다.
