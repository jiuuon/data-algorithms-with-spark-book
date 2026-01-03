# Chapter 9: 클래식 데이터 디자인 패턴 (Classic Data Design Patterns)

이 장에서는 대부분의 빅데이터 솔루션에서 사용되는 가장 기본적이고 클래식한 데이터 디자인 패턴에 대해 논의합니다. 이러한 디자인 패턴은 간단하지만 많은 일반적인 데이터 문제를 해결하는 데 유용하며, 이 책의 예제에서 많이 사용했습니다.

## 다루는 디자인 패턴 목록

1. **Input-Map-Output**
2. **Input-Filter-Output**
3. **Input-Map-Reduce-Output**
4. **Input-Multiple-Maps-Reduce-Output**
5. **Input-Map-Combiner-Reduce-Output**
6. **Input-MapPartitions-Reduce-Output**
7. **Input-Inverted-Index-Pattern-Output**

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 디자인 패턴이란?

컴퓨터 과학과 소프트웨어 엔지니어링에서 일반적으로 발생하는 문제가 주어졌을 때, **디자인 패턴**은 해당 문제에 대한 **재사용 가능한 솔루션**입니다. 이것은 문제를 해결하는 방법에 대한 템플릿 또는 모범 사례이며, 코드로 직접 변환할 수 있는 완성된 디자인이 아닙니다. 이 장에서 제시된 패턴은 광범위한 데이터 분석 작업을 처리할 수 있도록 도와줍니다.

> **참고**: 이 장에서 논의되는 데이터 디자인 패턴은 기본 패턴입니다. 요구 사항에 따라 자체적으로 만들 수 있습니다. 추가 예제는 Jeffrey Dean과 Sanjay Ghemawat의 "MapReduce: Simplified Data Processing on Large Clusters"를 참조하세요.

---

## MapReduce vs Spark

**MapReduce**는 Hadoop 클러스터에서 수백 또는 수천 개의 서버에 걸쳐 대규모 병렬 및 분산 확장성을 가능하게 하는 프로그래밍 패러다임입니다. 일반적인 MapReduce 작업은 드라이버와 세 가지 함수로 구성됩니다:

- `map()`: Spark의 `map()`, `flatMap()`, `filter()`와 동등한 기능 제공
- `reduce()`: Spark의 `reduceByKey()`, `groupByKey()`와 동등한 기능 제공
- `combine()`: 선택적 로컬 리듀서

그러나 **Spark의 구현은 이러한 함수에 제한되지 않습니다**. Spark는 MapReduce의 **상위 집합**으로 생각할 수 있으며, 더 높은 수준의 데이터 추상화(RDD 및 DataFrame)와 데이터 문제 해결을 위한 매우 풍부한 API를 제공합니다. 여기에 제시된 데이터 디자인 패턴 구현은 MapReduce 패러다임이 아닌 **PySpark**를 사용합니다.

---

## 1. Input-Map-Output

**Input-Map-Output**은 데이터 분석을 위한 **가장 간단한 디자인 패턴**입니다. 파일 집합에서 입력을 읽고, 각 레코드에 일련의 함수를 적용한 다음, 원하는 출력을 생성합니다.

```
[Input Files] → [Mapper Function] → [Output]
```

*그림 9-1. Input-Map-Output 디자인 패턴*

**특징:**
- 리덕션이 관여하지 않음
- 때때로 맵 단계는 데이터를 정리하고 다시 포맷하는 데 사용됨
- 입력 데이터의 형식을 변경하고 출력 데이터를 생성하는 데 사용되는 매우 일반적인 디자인 패턴

### RDD 솔루션

#### 예제 1: 성별 정규화

입력 레코드에 다음과 같은 값을 포함할 수 있는 성별 필드가 있다고 가정합니다:

- **여성 표현**: "0", "f", "F", "Female", "female"
- **남성 표현**: "1", "m", "M", "Male", "male"

성별 필드를 `{"female", "male", "unknown"}`으로 정규화하고자 합니다.

**입력 레코드 형식:**
```
<user_id><,><gender><,><address>
```

**매퍼 함수:**
```python
def normalize_gender(rec):
    tokens = rec.split(",")
    user_id = tokens[0]
    gender = tokens[1].lower()
    if gender in ('0', 'f', 'female'):
        normalized_gender = "female"
    elif gender in ('1', 'm', 'male'):
        normalized_gender = "male"
    else:
        normalized_gender = "unknown"
    
    return (user_id, normalized_gender, tokens[2])
```

**변환:**
```python
# source rdd : RDD[String]
# target rdd_mapped : RDD[(String, String, String)]
# RDD.map()은 1-to-1 변환
rdd_mapped = rdd.map(normalize_gender)
```

#### 예제 2: 영화 평점 페어 생성

`<user_id><,><movie_id><,><rating>` 형식의 영화 평점 레코드에서 레코드당 `(<movie_id>, (<user_id>, <rating>))` (key, value) 페어를 생성합니다.

```python
def create_pair(rec):
    tokens = rec.split(",")
    user_id = tokens[0]
    movie_id = tokens[1]
    rating = int(tokens[2])
    
    return (movie_id, (user_id, rating))
```

#### flatMap()을 사용한 매핑 및 필터링

단일 입력 레코드를 여러 대상 요소로 매핑하려면 Spark의 `flatMap()` 변환을 사용합니다.

```python
# source_rdd: RDD[V]
# target_rdd: RDD[T]
target_rdd = source_rdd.flatMap(custom_map_function)

def custom_map_function(v):
    t = <v를 사용하여 T 데이터 유형 요소의 iterable 생성>
    return t
```

**바이그램 필터링 예제:**

```python
records = ['w1,w2;w3,w4', 'w9', 'w5,w6;w7,w8;w10,w11']
rdd = spark.sparkContext.parallelize(records)

def map_and_filter(rec):
    if ";" in rec:
        bigrams = rec.split(";")
        result = []
        for bigram in bigrams:
            words = bigram.split(",")
            if len(words) == 2: 
                result.append(bigram)
        return result
    else:
        words = rec.split(",")
        if len(words) == 2: 
            return [rec]
        else: 
            return []

# flatMap()으로 매핑 및 필터링
mapped_and_filtered = rdd.flatMap(map_and_filter)
mapped_and_filtered.collect()
# 출력: ['w1,w2', 'w3,w4', 'w5,w6', 'w7,w8', 'w10,w11']
```

### DataFrame 솔루션

Spark의 DataFrame에는 명시적인 `map()` 함수가 없지만, 여러 방법으로 `map()` 동등성을 달성할 수 있습니다:
- `DataFrame.withColumn()`: 새 열 추가
- `DataFrame.drop()`: 기존 열 삭제

**DataFrame 생성:**
```python
tuples3 = [ ('alex', 800, 8), ('jane', 420, 4),
            ('bob', 380, 5), ('betty', 700, 10),
            ('ted', 480, 10), ('mary', 500, 0) ]
column_names = ["name", "weekly_pay", "overtime_hours"]
df = spark.createDataFrame(tuples3, column_names)
```

**출력:**
```
+-----+----------+--------------+
|name |weekly_pay|overtime_hours|
+-----+----------+--------------+
|alex |800       |8             |
|jane |420       |4             |
|bob  |380       |5             |
|betty|700       |10            |
|ted  |480       |10            |
|mary |500       |0             |
+-----+----------+--------------+
```

**총 급여 계산 (초과 근무 시간당 $20):**

```python
def compute_total_pay(weekly_pay, overtime_hours):
    return (weekly_pay + (overtime_hours * 20))

# 방법 1: RDD 변환 사용
df2 = df.rdd.map(lambda x: (x["name"], x["weekly_pay"], x["overtime_hours"],
    compute_total_pay(x["weekly_pay"], x["overtime_hours"])))\
    .toDF(["name", "weekly_pay", "overtime_hours", "total_pay"])

# 방법 2: withColumn() 사용
import pyspark.sql.functions as F
df4 = df.withColumn("total_pay",
    F.lit(compute_total_pay(df.weekly_pay, df.overtime_hours)))
```

### Flat Mapper 기능 (explode)

DataFrame에는 `flatMap()` 변환이 없지만, `explode()` 함수를 제공합니다. 이 함수는 주어진 열(리스트 또는 딕셔너리로 표현)의 각 요소에 대해 새 행을 반환합니다.

```python
some_data = [
    ('alex', ['Java','Scala', 'Python'], ['MS', 'PHD']),
    ('jane', ['Cobol','Snobol'], ['BS', 'MS']),
    ('bob', ['C++'], ['BS', 'MS', 'PHD']),
    ('ted', [], ['BS', 'MS']),
    ('max', ['FORTRAN'], []),
    ('dan', [], [])
]

df = spark.createDataFrame(data=some_data,
    schema = ['name', 'languages', 'education'])

# languages 열 explode
from pyspark.sql.functions import explode
exploded_1 = df.select(df.name,
    explode(df.languages).alias('language'), df.education)

# education 열 explode
exploded_2 = exploded_1.select(exploded_1.name, exploded_1.language,
    explode(exploded_1.education).alias('degree'))
```

> **참고**: 열을 explode할 때 열이 빈 리스트이면 해당 행은 explode 결과에서 삭제됩니다.

---

## 2. Input-Filter-Output

**Input-Filter-Output** 디자인 패턴은 데이터 요구 사항을 충족하는 레코드를 유지하면서 원하지 않는 레코드를 제거하는 간단한 패턴입니다.

```
[Input Files] → [Filter Function] → [Filtered Output]
```

*그림 9-2. Input-Filter-Output 디자인 패턴*

**사용 사례**: 데이터셋이 크고 특정 부분에 집중하여 후속 분석을 수행하려는 경우

**예제**: URL 입력 레코드를 읽고 유효한 URL만 유지하고 유효하지 않은 URL은 삭제

```
http://cnn.com          ← 유효한 URL
htp://mysite.com        ← 유효하지 않은 URL
http://www.oreilly.com  ← 유효한 URL
https:/www.oreilly.com  ← 유효하지 않은 URL
```

### RDD 솔루션

```python
data = ['http://cnn.com', 'htp://mysite.com',
    'http://www.oreilly.com', 'https:/www.oreilly.com']

urls = spark.sparkContext.parallelize(data)

def is_valid_URL(url_as_str):
    if url_as_str is None: 
        return False
    lowercased = url_as_str.lower()
    if (lowercased.startswith('http://') or
        lowercased.startswith('https://')):
        return True
    else:
        return False

# 조건자를 만족하는 요소만 포함하는 새 RDD 반환
valid_urls = urls.filter(is_valid_URL)
valid_urls.collect()
# 출력: ['http://cnn.com', 'http://www.oreilly.com']
```

### DataFrame 솔루션

```python
data = [('http://cnn.com',), ('htp://mysite.com',),
    ('http://www.oreilly.com',), ('https:/www.oreilly.com',)]

# 단일 열 DataFrame 생성
df = spark.createDataFrame(data, ['url'])

# 원하지 않는 레코드 필터링
df.filter(df.url.startswith('http://') |
          df.url.startswith('https://')).show(truncate=False)
```

### DataFrame Filter

Spark의 `filter()` 함수는 주어진 조건에 따라 RDD/DataFrame에서 요소/행을 필터링하는 데 사용됩니다. SQL 배경이 있다면 `filter()` 함수 대신 `where()` 절을 사용할 수도 있습니다. 두 함수는 **정확히 동일하게 작동**합니다.

```python
# 단일 조건
df.filter(df.weekly_pay > 490).show()

# where 절 사용 (동일한 결과)
df.where(df.weekly_pay > 490).show()

# 다중 조건
df.filter((df.weekly_pay > 400) &
    (df.overtime_hours > 5)).show()
```

---

## 3. Input-Map-Reduce-Output

**Input-Map-Reduce-Output** 디자인 패턴은 키별 값의 합계나 평균을 찾는 것과 같은 **집계 작업**에 가장 일반적인 디자인 패턴입니다.

```
[Input] → [Map: create (key,value)] → [Reduce: aggregate] → [Output]
```

*그림 9-3. Input-Map-Reduce-Output 디자인 패턴*

### Spark에서 사용 가능한 솔루션

**Map 단계:**
- `map()`, `flatMap()`, `mapPartitions()`, `filter()`

**Reduce 단계:**
- `reduceByKey()`, `groupByKey()`, `aggregateByKey()`, `combineByKey()`

### 예제: 연령 그룹별 평균 급여

**입력 형식**: `<name><,><age><,><salary>`

**목표**: 연령 그룹(0-15, 16-20, 21-25, …, 96-100)별 평균 급여 계산

**매퍼 함수:**
```python
def create_key_value_pair(rec):
    tokens = rec.split(",")
    age = int(tokens[1])
    salary = tokens[2]
    if age < 16: return ('0-15', salary)
    if age < 21: return ('16-20', salary)
    # ...
    if age < 96: return ('91-95', salary)
    return ('96-100', salary)
```

**입력 예:**
```
alex,22,45000
bob,43,50000
john,23,65000
jane,41,48000
joe,44,66000
```

**매퍼 출력:**
```
('21-25', 45000)
('41-45', 54000)
('21-25', 67000)
('41-45', 68000)
('41-45', 70000)
```

#### groupByKey() 사용

```python
# rdd: RDD[(age-group, salary)]
grouped_by_age_group = rdd.groupByKey()

# 연령 그룹별 평균 계산
age_group_average = grouped_by_age_group.mapValues(lambda v: sum(v)/len(v))
```

#### reduceByKey() 사용 (컴바이너 사용)

컴바이너를 사용하려면 매퍼가 값을 `(sum, count)`로 생성해야 합니다:

```python
('21-25', (45000, 1))
('41-45', (54000, 1))
# ...
```

리듀서 함수가 **결합법칙과 교환법칙**을 따르도록 보장하기 위함입니다.

```python
# rdd: RDD[(key, (sum, count))]
reduced_by_age_group = rdd.reduceByKey(
    lambda x, y: (x[0]+y[0], x[1]+y[1])
)
# 결과: ('21-25', (112000, 2)), ('41-45', (192000, 3))

# 평균 계산
avg = reduced_by_age_group.mapValues(lambda v: v[0]/v[1])
# 결과: ('21-25', 56000), ('41-45', 64000)
```

#### combineByKey() 사용

```python
# C는 (sum-of-salaries, count-of-salaries)를 나타냄
combined = age_group_rdd.combineByKey(
    lambda v: (v, 1),                           # C 생성
    lambda C, v: (C[0]+v, C[1]+1),             # 파티션 내 값 병합
    lambda C1, C2: (C1[0]+C2[0], C1[1]+C2[1])  # 파티션 간 결합
)

avg_per_age_group = combined.mapValues(lambda C: C[0]/C[1])
```

> **참고**: `reduceByKey()`는 `combineByKey()`의 특별한 경우입니다. `reduceByKey()`의 경우 소스 및 대상 RDD는 `RDD[(K, V)]` 형식이어야 하지만, `combineByKey()`의 경우 소스 RDD는 `RDD[(K, V)]`이고 대상 RDD는 `RDD[(K, C)]`가 될 수 있으며, V와 C는 다른 데이터 유형일 수 있습니다.

### DataFrame 솔루션

```python
tuples4 = [("Illumina", "Alex", "San Diego", 100000),
           ("Illumina", "Bob", "San Diego", 220000),
           ("Google", "Rafa", "Menlo Park", 250000),
           ("IBM", "Joe", "San Jose", 160000)]
df = spark.createDataFrame(tuples4,
    ["company", "employee", "city", "salary"])

# describe()
df.describe().show()

# groupBy() 사용
df.groupBy('company').max().show()
df.groupBy('Company').sum().show()
df.groupBy("company").agg({'salary':'sum'}).show()

# 다중 집계
import pyspark.sql.functions as F
df.groupby('company').agg(
    F.min("salary").alias("minimum_salary"),
    F.max("salary").alias("maximum_salary")
).show()
```

---

## 4. Input-Multiple-Maps-Reduce-Output

**Input-Multiple-Maps-Reduce-Output** 디자인 패턴은 여러 맵, 조인 및 리덕션을 포함합니다. 이 디자인 패턴은 리듀서가 조인 작업을 수행하는 **reduce-side join**이라고도 합니다.

```
[Input-1] → [map1()] ──┐
                       ├→ [join()] → [reduce()] → [map3()] → [Output]
[Input-2] → [map2()] ──┘
```

*그림 9-4. Input-Map-Reduce-Output (reduce-side join) 디자인 패턴*

### 예제: 영화 평균 평점

**Movies 테이블:**
| Movie-ID | Movie-Name |
|----------|------------|
| 100 | Lion King |
| 200 | Star Wars |
| 300 | Fiddler on the Roof |

**Ratings 테이블:**
| Movie-ID | Rating | User-ID |
|----------|--------|---------|
| 100 | 4 | USER-1234 |
| 100 | 5 | USER-3467 |
| 200 | 4 | USER-1234 |
| 200 | 2 | USER-1234 |

**최종 출력 (AVG Rating 테이블):**
| Movie-ID | Movie-Name | AVG Rating |
|----------|------------|------------|
| 100 | Lion King | 4.5 |
| 200 | Star Wars | 3.0 |

### 단계별 과정

1. Input-1 읽기 → `map1()` 적용 → `(Movie-ID, Movie-Name)` 페어 생성
2. Input-2 읽기 → `map2()` 적용 → `(Movie-ID, Rating)` 페어 생성
3. `map1()`과 `map2()` 출력 간 `join()` 작업 수행
4. `Movie-ID`를 키로 사용하여 `join()` 출력을 reduce 및 aggregate
5. 간단한 매퍼(`map3()`)로 평점 평균 계산 및 최종 출력 생성

### RDD 솔루션

```python
def create_movie_pair(rec):
    tokens = rec.split(",")
    return (tokens[0], tokens[1])

def create_rating_pair(rec):
    tokens = rec.split(",")
    return (tokens[0], int(tokens[1]))  # User_ID 삭제

# RDD 생성
movies_by_name = ["100,Lion King", "200,Star Wars",
                  "300,Fiddler on the Roof", "400,X-Files"]
movies = spark.sparkContext.parallelize(movies_by_name)
movies_rdd = movies.map(create_movie_pair)
# [('100', 'Lion King'), ('200', 'Star Wars'), ...]

ratings_by_users = ["100,4,USER-1234", "100,5,USER-3467",
                    "200,4,USER-1234", "200,2,USER-1234"]
ratings = spark.sparkContext.parallelize(ratings_by_users)
ratings_rdd = ratings.map(create_rating_pair)
# [('100', 4), ('100', 5), ('200', 4), ('200', 2)]

# 조인
joined = ratings_rdd.join(movies_rdd)
# [('200', (4, 'Star Wars')), ('200', (2, 'Star Wars')),
#  ('100', (4, 'Lion King')), ('100', (5, 'Lion King'))]

# 그룹화
grouped_by_movieid = joined.groupByKey().mapValues(lambda v: list(v))
# [('200', [(4, 'Star Wars'), (2, 'Star Wars')]),
#  ('100', [(4, 'Lion King'), (5, 'Lion King')])]

# 평균 계산
def find_avg_rating(values):
    total = 0
    for v in values:
        total += v[0]
        movie_name = v[1]
    return (movie_name, float(total)/len(values))

grouped_by_movieid.mapValues(find_avg_rating).collect()
# [('200', ('Star Wars', 3.0)), ('100', ('Lion King', 4.5))]
```

### DataFrame 솔루션

```python
# DataFrame 생성
movies_by_name = [('100', 'Lion King'), ('200', 'Star Wars'),
                  ('300', 'Fiddler on the Roof'), ('400', 'X-Files')]
movies_df = spark.createDataFrame(movies_by_name, ["movie_id", "movie_name"])

ratings_by_user = [('100', 4, 'USER-1234'), ('100', 5, 'USER-3467'),
                   ('200', 4, 'USER-1234'), ('200', 2, 'USER-1234')]
ratings_df = spark.createDataFrame(ratings_by_user,
    ["movie_id", "rating", "user_id"]).drop("user_id")

# 조인
joined = ratings_df.join(movies_df, "movie_id")

# 그룹화 및 평균
output = joined.groupBy("movie_id", "movie_name").avg()
output.show()
# +--------+----------+-----------+
# |movie_id|movie_name|avg(rating)|
# +--------+----------+-----------+
# |     200| Star Wars|        3.0|
# |     100| Lion King|        4.5|
# +--------+----------+-----------+
```

---

## 5. Input-Map-Combiner-Reduce-Output

**Input-Map-Combiner-Reduce-Output** 디자인 패턴은 Input-Map-Reduce-Output과 매우 유사합니다. 주요 차이점은 변환 속도를 높이기 위해 **컴바이너**도 사용된다는 것입니다.

```
[Input] → [Map] → [Combiner] → [Reduce] → [Output]
```

*그림 9-5. Input-Map-Combine-Reduce-Output 디자인 패턴*

### 컴바이너란?

MapReduce 패러다임에서 **컴바이너**(세미-리듀서라고도 함)는 워커 노드의 각 파티션에 대한 매퍼 함수의 출력을 받아들이고, 키당 결과를 집계한 다음, 최종적으로 출력 (key, value) 페어를 리듀서 함수에 전달하는 선택적 함수입니다.

**Spark에서 컴바이너는 각 워커 노드와 파티션에서 자동으로 실행**되며 특별한 컴바이너 함수를 작성할 필요가 없습니다. 예: `reduceByKey()` 변환

### 컴바이너 예제

키별로 값을 합산하는 것이 목표이고 다음 (key, value) 페어가 동일한 파티션에 있다고 가정합니다:

```
(K1, 30), (K1, 40),
(K2, 5), (K2, 6), (K2, 7)
```

컴바이너의 역할은 이를 다음과 같이 요약하는 것입니다:
```
(K1, 70), (K2, 18)
```

### 평균 계산의 문제점

도시와 관련 온도를 나타내는 입력이 있고 각 도시의 평균 온도를 찾는 것이 목표라고 가정합니다.

**잘못된 접근:**
```python
# 경고: 이것은 작동하지 않습니다
avg_per_city = source_rdd.reduceByKey(
    lambda t1, t2: (t1+t2)/2
)
```

문제는 **평균 함수가 결합법칙을 따르지 않는다**는 것입니다:

```
AVG(1, 2, 3, 4, 5) != AVG(AVG(1, 2), AVG(3, 4, 5))
```

**예시:**
```
Partition-1:
  (Paris, 20)
  (Paris, 30)

Partition-2:
  (Paris, 40)
  (Paris, 50)
  (Paris, 60)
```

잘못된 변환 결과:
```
Partition-1: (Paris, (20+30)/2) = (Paris, 25)
Partition-2: (Paris, (40+50)/2) = (Paris, 45)
            (Paris, (45+60)/2) = (Paris, 52.5)
최종: (Paris, (25+52.5)/2) = (Paris, 38.75)
```

38.75는 (20, 30, 40, 50, 60)의 평균이 아닙니다! 올바른 평균은 (20 + 30 + 40 + 50 + 60) / 5 = **40**입니다.

### 올바른 솔루션

매퍼의 출력을 **교환법칙과 결합법칙**을 따르도록 수정합니다.

```python
sample_cities = [('Paris', 20), ('Paris', 30),
    ('Paris', 40), ('Paris', 50), ('Paris', 60),
    ('Cupertino', 40), ('Cupertino', 60)]

cities_rdd = spark.sparkContext.parallelize(sample_cities)

# (city, (sum-of-temp, count-of-temp))로 변환
cities_sum_count = cities_rdd.mapValues(lambda v: (v, 1))

# 덧셈은 (sum, count) 튜플에 대해 교환법칙과 결합법칙을 따름
cities_reduced = cities_sum_count.reduceByKey(
    lambda x, y: (x[0]+y[0], x[1]+y[1])
)

# 도시별 온도 평균 계산
avg_per_city = cities_reduced.mapValues(lambda v: v[0]/v[1])
```

### combineByKey() 사용

```python
avg_per_city = cities_rdd.combineByKey(
    lambda v: (v, 1),                           # C 생성 (sum, count)
    lambda C, v: (C[0]+v, C[1]+1),             # 파티션 내 값 병합
    lambda C1, C2: (C1[0]+C2[0], C1[1]+C2[1])  # 파티션 결합
).mapValues(lambda v: v[0]/v[1])
```

> **중요**: 컴바이너가 올바르게 작동하고 의미적으로 정확하려면 매퍼가 출력하는 중간 값이 **모노이드**여야 하고 **교환법칙과 결합법칙**의 대수적 법칙을 따라야 합니다. 자세한 내용은 Jimmy Lin의 "Monoidify! Monoids as a Design Principle for Efficient MapReduce Algorithms"를 참조하세요.

---

## 6. Input-MapPartitions-Reduce-Output

**Input-MapPartitions-Reduce-Output**은 각 요소가 아닌 **각 파티션**(수천 또는 수백만 개의 요소를 가질 수 있음)에 함수를 적용하는 매우 중요한 데이터 디자인 패턴입니다.

```
[Input: 수십억 레코드] → [mapPartitions(): N개 파티션 처리] → [Reducer: 결과 집계] → [Output: 단일 CDS]
```

*그림 9-6. Input-MapPartitions-Reduce-Output 디자인 패턴*

### 시나리오

**Input**: 수십억 개의 레코드

**Processing**: 
- 입력을 N개 파티션으로 분할
- 각 파티션을 커스텀 함수를 사용하여 독립적이고 동시에 분석/처리
- 배열, 리스트, 딕셔너리와 같은 **컴팩트 데이터 구조(CDS)** 생성
- 출력: CDS-1, CDS-2, …, CDS-N

**Reducer**: 
- 생성된 값 CDS-1, CDS-2, …, CDS-N에서 작동
- 출력: 배열, 리스트, 딕셔너리와 같은 단일 컴팩트 데이터 구조

### map() vs mapPartitions() 차이점

- **map()**: 소스 RDD의 **각 요소**를 함수를 적용하여 대상 RDD의 단일 요소로 변환
- **mapPartitions()**: 소스 RDD의 **각 파티션**(수천 또는 수백만 개의 요소로 구성)을 결과의 여러 요소(아마도 없음)로 변환

### 예제: 성별별 급여 합계

**입력 형식**: `<name><,><gender><,><salary>`

**목표**: 성별에 따라 직원의 급여 합계 찾기

**예상 출력:**
```python
("male", (total-number-of-males, sum-of-salaries-for-males))
("female", (total-number-of-females, sum-of-salaries-for-females))
("unknown", (total-number-of-unknowns, sum-of-salaries-for-unknowns))
```

**샘플 입력:**
```
alex,male,22000
david,male,45000
jane,female,38000
mary,female,39000
max,male,55000
nancy,female,67000
ted,x,45000
sam,x,32000
rafa,male,100000
```

### 순진한 솔루션의 문제점

`groupByKey()` 변환을 사용하여 (key, value) 페어를 생성하고 결과를 집계하는 순진한 솔루션의 문제점:

1. **수십억 개의 (key, value) 페어**를 생성하여 클러스터 네트워크를 혼잡하게 함
2. 키가 세 개뿐이므로 `groupByKey()` 사용 시 각 키에 수십억 개의 값이 있어 **OOM 오류** 발생 가능
3. 키가 세 개뿐이므로 클러스터가 효율적으로 활용되지 않을 수 있음

### mapPartitions() 솔루션

```
Partition-1:
   alex,male,22000
   david,male,45000
   jane,female,38000
   mary,female,39000
   max,male,55000

Partition-2:
   nancy,female,67000
   ted,x,45000
   sam,x,32000
   rafa,male,100000
```

**mapPartitions() 적용 후:**
```python
# Partition-1:
{
    "male": (122000, 3),
    "female": (77000, 2)
}

# Partition-2:
{
    "male": (100000, 1),
    "female": (67000, 1),
    "unknown": (77000, 2)
}
```

**최종 리덕션:**
```python
# 최종 출력:
{
    "male": (222000, 4),
    "female": (144000, 3),
    "unknown": (77000, 2)
}
```

### mapPartitions()의 장점

1. **확장성 문제 없음**: 파티션당 하나의 간단하고 작은 데이터 구조를 생성
2. **성능**: 모든 데이터가 단일 서버 노드에 있으므로 셔플(직렬화 및 네트워크 트래픽) 오버헤드 감소
3. **중량급 초기화 허용**: 요소당이 아닌 파티션당 초기화 수행 가능

```python
# source_rdd: RDD[V]
# target_rdd: RDD[T]
target_rdd = source_rdd.mapPartitions(custom_func)

def custom_func(partition):
    database_connection = <중량급-작업-초기화>
    target_data_structure = <초기화>
    for element in partition:
        target_data_structure = update(element,
                                       target_data_structure,
                                       database_connection)
    close(database_connection)
    return target_data_structure
```

---

## 7. Inverted Index (역 인덱스)

컴퓨터 과학에서 **역 인덱스**는 콘텐츠(단어나 숫자 등)에서 테이블, 문서 또는 문서 집합에서의 위치로의 매핑을 저장하는 데이터베이스 인덱스입니다.

### 예제

**입력:**
```
doc1: ant, dog
doc2: ant, frog
doc3: dog
doc4: ant
```

**역 인덱스 (출력):**
```
frog: [doc2]
ant: [doc1, doc2, doc4]
dog: [doc1, doc3]
```

이제 "dog"를 검색하면 [doc1, doc3]에 있다는 것을 알 수 있습니다.

### 역 인덱스의 장단점

**장점:**
- 빠른 전체 텍스트 검색 가능 (데이터베이스에 문서가 추가될 때 처리 비용 증가)
- 개발이 쉬움

**단점:**
- 큰 저장 오버헤드
- 업데이트, 삭제 및 삽입 작업과 관련된 높은 유지 관리 비용

### 문제 정의

셰익스피어 작품이 여러 파일에 분할되어 있는 데이터셋이 있다고 가정합니다. 모든 단어 목록, 각 단어가 나타나는 파일, 나타나는 횟수를 포함하는 인덱스를 생성하려고 합니다.

**입력**: 35개의 텍스트 파일
```
0ws0110.txt
0ws0210.txt
...
0ws4210.txt
```

**출력 형식:**
```
(word, [(filename1, frequency1), (filename2, frequency2), ...])
```

### PySpark 솔루션

**샘플 입력:**
```bash
$ cat /tmp/documents/file1.txt
fox jumped
fox jumped high
fox jumped and jumped

$ cat /tmp/documents/file2.txt
fox jumped
fox jumped high
bear ate fox
bear ate honey

$ cat /tmp/documents/file3.txt
fox jumped
bear ate honey
```

#### 단계 1: 입력 파일 읽기

```python
docs_path = '/tmp/documents/'
rdd = spark.sparkContext.wholeTextFiles(docs_path)
# [('file:/tmp/documents/file2.txt', 'fox jumped\nfox jumped high\n...'), ...]
```

#### 단계 2: ((word, document), 1) 페어 생성

```python
def get_document_name(path):
    tokens = path.split("/")
    return tokens[-1]

rdd2 = rdd.map(lambda x: (get_document_name(x[0]), x[1]))
rdd3 = rdd2.map(lambda x: (x[0], x[1].splitlines()))

def create_pairs(tuple2):
    document = tuple2[0]
    records = tuple2[1]
    pairs = []
    for rec in records:
        for word in rec.split(" "):
            pairs.append((word, document))
    return pairs

rdd4 = rdd3.flatMap(create_pairs)
# [('fox', 'file2.txt'), ('jumped', 'file2.txt'), ...]

rdd5 = rdd4.map(lambda x: (x, 1))
# [(('fox', 'file2.txt'), 1), (('jumped', 'file2.txt'), 1), ...]
```

#### 단계 3: 리덕션으로 카운트 합산

```python
frequencies = rdd5.reduceByKey(lambda x, y: x+y)
# [(('fox', 'file2.txt'), 3), (('jumped', 'file2.txt'), 2), ...]
```

#### 단계 4: 경로를 값 부분으로 이동

```python
# ((word, path), frequency) => (word, (path, frequency))
mapped = frequencies.map(lambda v: (v[0][0], (v[0][1], v[1])))
# [('fox', ('file2.txt', 3)), ('jumped', ('file2.txt', 2)), ...]
```

#### 단계 5: 역 인덱스 생성

```python
inverted_index = mapped.groupByKey()
inverted_index.mapValues(lambda values: list(values)).collect()
# [('fox', [('file2.txt', 3), ('file1.txt', 3), ('file3.txt', 1)]),
#  ('bear', [('file3.txt', 1), ('file2.txt', 2)]),
#  ('honey', [('file3.txt', 1), ('file2.txt', 1)]), ...]
```

#### combineByKey()를 사용한 대안

```python
def to_list(a):
    return [a]

def append(a, b):
    a.append(b)
    return a

def extend(a, b):
    a.extend(b)
    return a

inverted_index = mapped.combineByKey(to_list, append, extend)
```

#### 단계 6: 역 인덱스 저장

```python
inverted_index.saveAsTextFile("/tmp/output/")
```

---

## 요약 (Summary)

이 장에서는 간단한 예제를 통해 가장 일반적이고 기본적인 데이터 분석 디자인 패턴을 제시하고 PySpark를 사용한 구현을 보여주었습니다.

**주요 내용:**

1. **Input-Map-Output**: 가장 간단한 패턴, 데이터 정리 및 형식 변환에 사용
2. **Input-Filter-Output**: 조건을 만족하는 레코드만 유지
3. **Input-Map-Reduce-Output**: 집계 작업에 가장 일반적인 패턴
4. **Input-Multiple-Maps-Reduce-Output**: 여러 입력의 조인과 리덕션
5. **Input-Map-Combiner-Reduce-Output**: 컴바이너로 변환 속도 향상
6. **Input-MapPartitions-Reduce-Output**: 파티션 단위 처리로 성능 최적화
7. **Inverted Index**: 빠른 검색을 위한 인덱스 생성

> **권장사항**: 새로운 커스텀 데이터 변환을 만들기 전에 사용 가능한 PySpark API를 연구하고 가능하면 사용하세요 (이러한 API는 엄격하게 테스트되었으므로 자신 있게 사용할 수 있습니다). Spark 변환의 조합을 사용하면 거의 모든 데이터 문제를 해결할 수 있습니다.

다음 장에서는 프로덕션 환경을 위한 몇 가지 실용적인 데이터 디자인 패턴을 소개합니다.
