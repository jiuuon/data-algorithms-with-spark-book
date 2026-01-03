# Chapter 11: 조인 디자인 패턴 (Join Design Patterns)

이 장에서는 데이터셋을 조인하기 위한 **실용적인 디자인 패턴**을 살펴봅니다. 이전 장들과 마찬가지로 실제 환경에서 유용한 패턴에 집중합니다.

PySpark는 RDD(`pyspark.RDD.join()`)와 DataFrame(`pyspark.sql.DataFrame.join()`)에 대한 기본 조인 연산을 지원하며, 이는 대부분의 사용 사례에 충분합니다. 그러나 이 조인이 비용이 많이 드는 상황이 있으므로, 유용할 수 있는 **특수 조인 알고리즘**도 보여드리겠습니다.

**이 장에서 다루는 내용:**
- 두 데이터셋 조인의 기본 개념
- 유용하고 실용적인 조인 디자인 패턴 예제
- MapReduce 패러다임에서 조인 연산 구현 방법
- Spark의 변환을 사용하여 조인 수행 방법
- RDD와 DataFrame을 사용한 맵-사이드 조인
- 블룸 필터를 사용한 효율적인 조인

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 조인 연산 소개 (Introduction to the Join Operation)

관계형 데이터베이스 세계에서 공통 키를 가진 두 테이블(일명 "릴레이션")을 조인하는 것은 자주 수행되는 연산입니다. **키**는 테이블에서 각 레코드(튜플 또는 행)를 고유하게 식별할 수 있는 하나 이상의 열에 있는 속성 또는 속성 집합입니다.

### 조인 정의

두 테이블 T1과 T2가 있다고 가정합니다:

```
T1 = {(k1, v1)}
T2 = {(k2, v2)}
```

여기서:
- `k1`은 T1의 키이고 `v1`은 연관된 속성
- `k2`는 T2의 키이고 `v2`는 연관된 속성

**내부 조인(inner join)** 은 두 개 이상의 테이블에서 일치하는 키가 있는 행을 결합하여 새 테이블을 만듭니다:

```
T1.join(T2) = {(k, (v1, v2))}
T2.join(T1) = {(k, (v2, v1))}
```

여기서:
- `k = k1 = k2`
- `(k, v1)`은 T1에 있음
- `(k, v2)`는 T2에 있음

### 조인 예제

```python
>>> d1 = [('a', 10), ('a', 11), ('a', 12), ('b', 100), ('b', 200), ('c', 80)]
>>> T1 = spark.createDataFrame(d1, ['id', 'v1'])
>>> T1.show()
+---+---+
| id| v1|
+---+---+
|  a| 10|
|  a| 11|
|  a| 12|
|  b|100|
|  b|200|
|  c| 80|
+---+---+

>>> d2 = [('a', 40), ('a', 50), ('b', 300), ('b', 400), ('d', 90)]
>>> T2 = spark.createDataFrame(d2, ['id', 'v2'])
>>> T2.show()
+---+---+
| id| v2|
+---+---+
|  a| 40|
|  a| 50|
|  b|300|
|  b|400|
|  d| 90|
+---+---+

# 내부 조인 (Spark의 기본 조인 유형)
>>> joined = T1.join(T2, (T1.id == T2.id))
>>> joined.show(100, truncate=False)
+---+---+---+---+
|id |v1 |id |v2 |
+---+---+---+---+
|a  |10 |a  |50 |
|a  |10 |a  |40 |
|a  |11 |a  |50 |
|a  |11 |a  |40 |
|a  |12 |a  |50 |
|a  |12 |a  |40 |
|b  |100|b  |400|
|b  |100|b  |300|
|b  |200|b  |400|
|b  |200|b  |300|
+---+---+---+---+
```

> **참고**: id가 c(T1에서)와 d(T2에서)인 행은 삭제됩니다. 다른 테이블에 일치하는 행이 없기 때문입니다.

### 일반적인 조인 유형

**INNER JOIN(T1, T2)**
- 두 테이블에 공통인 키에 일치하는 값이 있을 때마다 T1과 T2의 레코드를 결합

**LEFT JOIN(T1, T2)**
- 왼쪽 테이블(T1)의 모든 레코드와 오른쪽 테이블(T2)에서 일치하는 레코드를 반환
- 특정 레코드에 일치하는 항목이 없으면 오른쪽 테이블의 해당 열에 NULL이 표시됨

**RIGHT JOIN(T1, T2)**
- 오른쪽 테이블(T2)의 모든 행과 왼쪽 테이블(T1)에서 일치하는 행을 반환
- 왼쪽에 일치하는 행이 없는 행의 경우 결과 집합에 null이 포함됨

### 조인의 비용

두 테이블을 조인하는 것은 **카테시안 곱**(두 집합 A와 B에 대해 x가 A에 있고 y가 B에 있는 모든 순서쌍 (x, y)의 집합)을 찾아야 할 수 있으므로 잠재적으로 비용이 많이 드는 연산입니다.

**빅데이터 예제**: 테이블 T1에 30억 개의 행이 있고 테이블 T2에 100만 개의 행이 있다면, 이 두 테이블의 카테시안 곱은 **3경(3 x 10^15)개의 데이터 포인트**를 가집니다!

---

## MapReduce에서의 조인 (Join in MapReduce)

이 섹션은 분산 컴퓨팅 환경에서 `join()` 함수를 구현하는 방법을 보여주기 위한 교육 목적으로 제공됩니다.

두 릴레이션 R(k, b)와 S(k, c)가 있다고 가정합니다. 여기서 k는 공통 키이고 b와 c는 각각 R과 S의 속성을 나타냅니다.

### Map 단계

**릴레이션 R 매핑:**
```python
# key: 릴레이션 R
# value: R의 (k, b) 튜플
def map(key, value):
    emit(k, ("R", b))
```

**릴레이션 S 매핑:**
```python
# key: 릴레이션 S
# value: S의 (k, c) 튜플
def map(key, value):
    emit(k, ("S", c))
```

**매퍼 출력 (정렬 및 셔플 단계에 제공):**
```
(k1, "R", r1)
(k1, "R", r2)
...
(k1, "S", s1)
(k1, "S", s2)
...
(k2, "R", r3)
(k2, "R", r4)
...
(k2, "S", s3)
(k2, "S", s4)
...
```

### 정렬 및 셔플 단계

MapReduce의 마법이 일어나는 곳입니다. SQL의 `GROUP BY` 함수와 유사합니다. 모든 매퍼가 완료되면 출력이 정렬되고 셔플되어 리듀서에 입력으로 전송됩니다.

**정렬 및 셔플 출력:**
```
(k1, [("R", r1), ("R", r2), ..., ("S", s1), ("S", s2), ...])
(k2, [("R", r3), ("R", r4), ..., ("S", s3), ("S", s4), ...])
...
```

### Reduce 단계

각 키 k에 대해 두 개의 리스트를 만듭니다:
- `list_R`: 릴레이션 R의 값/속성을 보유
- `list_S`: 릴레이션 S의 값/속성을 보유

그런 다음 `list_R`과 `list_S`의 **카테시안 곱**을 식별하여 조인 튜플을 찾습니다:

```python
def reduce(key, values):
    list_R = []
    list_S = []
    for tuple in values:
        relation = tuple[0]
        attributes = tuple[1]
        if relation == "R":
            list_R.append(attributes)
        else:
            list_S.append(attributes)
    
    if len(list_R) == 0 or len(list_S) == 0:
        # 공통 키 없음
        return
    
    # 카테시안 곱 수행
    for r in list_R:
        for s in list_S:
            emit(key, (r, s))
```

**리듀서 출력 예:**
키 k가 값 리스트 `[("R", v1), ("R", v2), ("S", w1), ("S", w2)]`를 가지면 네 개의 (key, value) 쌍을 내보냅니다:
```
(k, (v1, w1))
(k, (v1, w2))
(k, (v2, w1))
(k, (v2, w2))
```

---

## PySpark에서의 구현

`join()` 함수를 사용하지 않고 PySpark에서 두 데이터셋의 자연 조인을 구현하는 방법을 보여줍니다. 필요한 경우 커스텀 조인을 수행하는 데 사용할 수 있습니다.

```python
d1 = [('a', 10), ('a', 11), ('a', 12), ('b', 100), ('b', 200), ('c', 80)]
d2 = [('a', 40), ('a', 50), ('b', 300), ('b', 400), ('d', 90)]
T1 = spark.sparkContext.parallelize(d1)
T2 = spark.sparkContext.parallelize(d2)

# 릴레이션 이름을 포함하도록 RDD 매핑
t1_mapped = T1.map(lambda x: (x[0], ("T1", x[1])))
t2_mapped = T2.map(lambda x: (x[0], ("T2", x[1])))

# 두 데이터셋을 단일 데이터셋으로 결합
combined = t1_mapped.union(t2_mapped)

# groupByKey() 변환 수행
grouped = combined.groupByKey()

# 카테시안 곱 함수
import itertools

def cartesian_product(entry):
    T1 = []
    T2 = []
    key = entry[0]
    values = entry[1]
    for tuple in values:
        relation = tuple[0]
        attributes = tuple[1]
        if relation == "T1":
            T1.append(attributes)
        else:
            T2.append(attributes)
    
    if len(T1) == 0 or len(T2) == 0:
        return []  # 공통 키 없음
    
    # T1과 T2의 카테시안 곱 수행
    joined_elements = []
    for element in itertools.product(T1, T2):
        joined_elements.append((key, element))
    return joined_elements

joined = grouped.flatMap(cartesian_product)
```

---

## RDD를 사용한 맵-사이드 조인 (Map-Side Join Using RDDs)

조인은 공통 키를 기반으로 두 개 이상의 데이터셋에서 레코드를 결합하는 데 사용되는 잠재적으로 비용이 많이 드는 연산입니다. 관계형 데이터베이스에서 인덱싱은 조인 연산의 비용을 줄이는 데 도움이 될 수 있지만, Hadoop 및 Spark와 같은 빅데이터 엔진은 **데이터 인덱싱을 지원하지 않습니다**.

### 맵-사이드 조인이란?

**맵-사이드 조인**은 실제 조인 함수(매퍼와 리듀서의 조합으로 수행)를 사용하는 대신 **매퍼만으로** 두 데이터셋을 조인하는 프로세스입니다.

**장점:**
- 셔플 및 리듀스 단계에서 정렬 및 병합에 소요되는 비용 감소
- 작업 실행 속도 향상, 성능 개선
- MapReduce 패러다임에서 셔플 및 정렬 단계의 필요성 완전히 제거

### SQL 예제

```sql
mysql> select * from emp;
+--------+----------+---------+
| emp_id | emp_name | dept_id |
+--------+----------+---------+
|   1000 | alex     | 10      |
|   2000 | ted      | 10      |
|   3000 | mat      | 20      |
|   4000 | max      | 20      |
|   5000 | joe      | 10      |
+--------+----------+---------+

mysql> select * from dept;
+---------+------------+---------------+
| dept_id | dept_name  | dept_location |
+---------+------------+---------------+
|      10 | ACCOUNTING | NEW YORK, NY  |
|      20 | RESEARCH   | DALLAS, TX    |
|      30 | SALES      | CHICAGO, IL   |
|      40 | OPERATIONS | BOSTON, MA    |
|      50 | MARKETING  | Sunnyvale, CA |
|      60 | SOFTWARE   | Stanford, CA  |
+---------+------------+---------------+

-- 내부 조인
mysql> select e.emp_id, e.emp_name, e.dept_id, d.dept_name, d.dept_location
       from emp e, dept d
       where e.dept_id = d.dept_id;
+--------+----------+---------+------------+---------------+
| emp_id | emp_name | dept_id | dept_name  | dept_location |
+--------+----------+---------+------------+---------------+
|   1000 | alex     | 10      | ACCOUNTING | NEW YORK, NY  |
|   2000 | ted      | 10      | ACCOUNTING | NEW YORK, NY  |
|   5000 | joe      | 10      | ACCOUNTING | NEW YORK, NY  |
|   3000 | mat      | 20      | RESEARCH   | DALLAS, TX    |
|   4000 | max      | 20      | RESEARCH   | DALLAS, TX    |
+--------+----------+---------+------------+---------------+
```

### 맵-사이드 조인이 적합한 경우

두 테이블 A와 B가 주어졌을 때:
- 테이블 A(팩트 테이블)가 **크고**
- 테이블 B(디멘전 테이블)가 **작거나 중간 크기**인 경우

맵-사이드 조인이 가장 적합합니다.

**수행 방법:**
1. B에서 해시 테이블을 생성하고 모든 노드에 브로드캐스트
2. 매퍼로 테이블 A의 모든 요소를 반복
3. 브로드캐스트된 해시 테이블을 통해 테이블 B의 관련 정보에 액세스

### PySpark 구현

```python
# EMP RDD 생성: RDD[(dept_id, (emp_id, emp_name))]
EMP = spark.sparkContext.parallelize([
    (10, (1000, 'alex')),
    (10, (2000, 'ted')),
    (20, (3000, 'mat')),
    (20, (4000, 'max')),
    (10, (5000, 'joe'))
])

# DEPT RDD 생성: RDD[(dept_id, (dept_name, dept_location))]
DEPT = spark.sparkContext.parallelize([
    (10, ('ACCOUNTING', 'NEW YORK, NY')),
    (20, ('RESEARCH', 'DALLAS, TX')),
    (30, ('SALES', 'CHICAGO, IL')),
    (40, ('OPERATIONS', 'BOSTON, MA')),
    (50, ('MARKETING', 'Sunnyvale, CA')),
    (60, ('SOFTWARE', 'Stanford, CA'))
])

# 일반 조인
>>> sorted(EMP.join(DEPT).collect())
[
    (10, ((1000, 'alex'), ('ACCOUNTING', 'NEW YORK, NY'))),
    (10, ((2000, 'ted'), ('ACCOUNTING', 'NEW YORK, NY'))),
    (10, ((5000, 'joe'), ('ACCOUNTING', 'NEW YORK, NY'))),
    (20, ((3000, 'mat'), ('RESEARCH', 'DALLAS, TX'))),
    (20, ((4000, 'max'), ('RESEARCH', 'DALLAS, TX')))
]
```

### 맵-사이드 조인 구현

```python
# 작은 테이블에서 해시 테이블 구축
def to_hash_table(dept_as_list):
    hash_table = {}
    for d in dept_as_list:
        dept_id = d[0]
        dept_name_location = d[1]
        hash_table[dept_id] = dept_name_location
    return hash_table

dept_hash_table = to_hash_table(DEPT.collect())

# 또는 collectAsMap() 사용
dept_hash_table = DEPT.collectAsMap()

# 해시 테이블 브로드캐스트
sc = spark.sparkContext
hash_table_broadcasted = sc.broadcast(dept_hash_table)

# 맵-사이드 조인 함수
def map_side_join(e):
    dept_id = e[0]
    hash_table = hash_table_broadcasted.value
    dept_name_location = hash_table[dept_id]
    return (e, dept_name_location)

# 조인 수행
joined = EMP.map(map_side_join)
```

### 맵-사이드 조인의 장단점

**장점:**
- 셔플 및 리듀스 단계에서 정렬 및 병합에 필요한 데이터 양을 최소화하여 조인 연산 비용 감소
- 작은 RDD/테이블을 브로드캐스트 변수로 만들어 셔플 방지
- 상당한 네트워크 I/O를 피함으로써 조인 연산 성능 향상

**단점:**
- 조인 연산을 수행하려는 RDD/테이블 중 하나가 **메모리에 들어갈 수 있을 만큼 작은** 경우에만 적합
- 두 테이블이 모두 크면 적합한 선택이 아님

---

## DataFrame을 사용한 맵-사이드 조인 (Map-Side Join Using DataFrames)

맵-사이드 조인은 테이블 중 하나(팩트 테이블)가 크고 다른 하나(디멘전 테이블)가 브로드캐스트할 수 있을 만큼 작을 때 의미가 있습니다.

### 예제 테이블

**표 11-1. Flights (팩트 테이블)**
| from | to  | airline | flight_number | departure |
|------|-----|---------|---------------|-----------|
| DTW  | ORD | SW      | 225           | 17:10     |
| DTW  | JFK | SW      | 355           | 8:20      |
| SEA  | JFK | DL      | 418           | 7:00      |
| SFO  | LAX | AA      | 1250          | 7:05      |
| SFO  | JFK | VX      | 12            | 7:05      |
| JFK  | LAX | DL      | 424           | 7:10      |
| LAX  | SEA | DL      | 5737          | 7:10      |

**표 11-2. Airports (디멘전 테이블)**
| code | name                         | city          | state |
|------|------------------------------|---------------|-------|
| DTW  | Detroit Airport              | Detroit       | MI    |
| ORD  | Chicago O'Hare               | Chicago       | IL    |
| JFK  | John F. Kennedy Airport      | New York      | NY    |
| LAX  | Los Angeles Airport          | Los Angeles   | CA    |
| SEA  | Seattle-Tacoma Airport       | Seattle       | WA    |
| SFO  | San Francisco Airport        | San Francisco | CA    |

**표 11-3. Airlines (디멘전 테이블)**
| code | airline_name       |
|------|--------------------|
| SW   | Southwest Airlines |
| AA   | American Airlines  |
| DL   | Delta Airlines     |
| VX   | Virgin America     |

### 목표

Flights 테이블을 확장하여 항공사 코드를 실제 항공사 이름으로, 공항 코드를 실제 공항 이름으로 대체합니다.

**표 11-4. 조인된 테이블**
| from city      | to city     | airline            | flight number | departure |
|----------------|-------------|--------------------| --------------|-----------|
| Detroit        | Chicago     | Southwest Airlines | 225           | 17:10     |
| Detroit        | New York    | Southwest Airlines | 355           | 8:20      |
| Seattle        | New York    | Delta Airlines     | 418           | 7:00      |
| San Francisco  | Los Angeles | American Airlines  | 1250          | 7:05      |
| San Francisco  | New York    | Virgin America     | 12            | 7:05      |
| New York       | Los Angeles | Delta Airlines     | 424           | 7:10      |
| Los Angeles    | Seattle     | Delta Airlines     | 5737          | 7:10      |

### 단계 1: Airports 캐시 생성

```python
>>> airports_data = [
...   ("DTW", "Detroit Airport", "Detroit", "MI"),
...   ("ORD", "Chicago O'Hare", "Chicago", "IL"),
...   ("JFK", "John F. Kennedy Int. Airport", "New York", "NY"),
...   ("LAX", "Los Angeles Int. Airport", "Los Angeles", "CA"),
...   ("SEA", "Seattle-Tacoma Int. Airport", "Seattle", "WA"),
...   ("SFO", "San Francisco Int. Airport", "San Francisco", "CA")
... ]

>>> airports_rdd = spark.sparkContext.parallelize(airports_data)\
...   .map(lambda tuple4: (tuple4[0], (tuple4[1], tuple4[2], tuple4[3])))

>>> airports_dict = airports_rdd.collectAsMap()
>>> airports_cache = spark.sparkContext.broadcast(airports_dict)
>>> airports_cache.value
{'DTW': ('Detroit Airport', 'Detroit', 'MI'),
 'ORD': ("Chicago O'Hare", 'Chicago', 'IL'),
 'JFK': ('John F. Kennedy Int. Airport', 'New York', 'NY'),
 'LAX': ('Los Angeles Int. Airport', 'Los Angeles', 'CA'),
 'SEA': ('Seattle-Tacoma Int. Airport', 'Seattle', 'WA'),
 'SFO': ('San Francisco Int. Airport', 'San Francisco', 'CA')}
```

### 단계 2: Airlines 캐시 생성

```python
>>> airlines_data = [
...   ("SW", "Southwest Airlines"),
...   ("AA", "American Airlines"),
...   ("DL", "Delta Airlines"),
...   ("VX", "Virgin America")
... ]

>>> airlines_rdd = spark.sparkContext.parallelize(airlines_data)\
...   .map(lambda tuple2: (tuple2[0], tuple2[1]))

>>> airlines_dict = airlines_rdd.collectAsMap()
>>> airlines_cache = spark.sparkContext.broadcast(airlines_dict)
>>> airlines_cache.value
{'SW': 'Southwest Airlines',
 'AA': 'American Airlines',
 'DL': 'Delta Airlines',
 'VX': 'Virgin America'}
```

### 단계 3: 팩트 테이블 생성

```python
>>> flights_data = [
...   ("DTW", "ORD", "SW", "225", "17:10"),
...   ("DTW", "JFK", "SW", "355", "8:20"),
...   ("SEA", "JFK", "DL", "418", "7:00"),
...   ("SFO", "LAX", "AA", "1250", "7:05"),
...   ("SFO", "JFK", "VX", "12", "7:05"),
...   ("JFK", "LAX", "DL", "424", "7:10"),
...   ("LAX", "SEA", "DL", "5737", "7:10")
... ]
>>> flight_columns = ["from", "to", "airline", "flight_number", "departure"]
>>> flights = spark.createDataFrame(flights_data, flight_columns)
>>> flights.show(truncate=False)
+----+---+-------+-------------+---------+
|from|to |airline|flight_number|departure|
+----+---+-------+-------------+---------+
|DTW |ORD|SW     |225          |17:10    |
|DTW |JFK|SW     |355          |8:20     |
|SEA |JFK|DL     |418          |7:00     |
|SFO |LAX|AA     |1250         |7:05     |
|SFO |JFK|VX     |12           |7:05     |
|JFK |LAX|DL     |424          |7:10     |
|LAX |SEA|DL     |5737         |7:10     |
+----+---+-------+-------------+---------+
```

### 단계 4: 맵-사이드 조인 적용

```python
>>> from pyspark.sql.functions import udf
>>> from pyspark.sql.types import StringType

>>> def get_airport(code):
...     return airports_cache.value[code][1]

>>> def get_airline(code):
...     return airlines_cache.value[code]

>>> airport_udf = udf(get_airport, StringType())
>>> airline_udf = udf(get_airline, StringType())

>>> flights.select(
        airport_udf("from").alias("from_city"),
        airport_udf("to").alias("to_city"),
        airline_udf("airline").alias("airline_name"),
        "flight_number", "departure").show(truncate=False)
+-------------+-----------+------------------+-------------+---------+
|from_city    |to_city    |airline_name      |flight_number|departure|
+-------------+-----------+------------------+-------------+---------+
|Detroit      |Chicago    |Southwest Airlines|225          |17:10    |
|Detroit      |New York   |Southwest Airlines|355          |8:20     |
|Seattle      |New York   |Delta Airlines    |418          |7:00     |
|San Francisco|Los Angeles|American Airlines |1250         |7:05     |
|San Francisco|New York   |Virgin America    |12           |7:05     |
|New York     |Los Angeles|Delta Airlines    |424          |7:10     |
|Los Angeles  |Seattle    |Delta Airlines    |5737         |7:10     |
+-------------+-----------+------------------+-------------+---------+
```

---

## 블룸 필터를 사용한 효율적인 조인 (Efficient Joins Using Bloom Filters)

### 블룸 필터 소개

**블룸 필터**는 요소가 집합의 멤버인지 여부를 테스트하는 데 사용할 수 있는 **공간 효율적인 확률적 데이터 구조**입니다.

**특성:**
- 실제로 집합의 멤버가 아닌 요소에 대해 true를 반환할 수 있음 (즉, **거짓 양성** 가능)
- 집합에 있는 요소에 대해서는 **절대** false를 반환하지 않음
- 쿼리는 **"집합에 있을 수 있음"** 또는 **"확실히 집합에 없음"** 을 반환
- 요소를 집합에 추가할 수 있지만 제거할 수는 없음
- 집합에 추가된 요소가 많을수록 거짓 양성 확률이 커짐

### 블룸 필터 구성

큰 집합 S = {x1, x2, …, xn}이 주어졌을 때:

1. **비트 배열 B**: m비트 배열(m > 1), 0으로 초기화
2. **해시 함수 집합**: {H1, H2, …, Hk}
3. **삽입**: Hi(xj) = a이면 B[a] = 1로 설정
4. **쿼리**: x ∈ S인지 확인하려면 Hi(x)에서 B를 확인. 모든 k 값이 1이어야 함

**거짓 양성 확률:**

```
(1 - (1 - 1/m)^(kn))^k ≈ (1 - e^(-kn/m))^k
```

**최적의 해시 함수 수:**

```
k = (m/n) * ln(2)
```

### 블룸 필터 예제

크기 10(m = 10)의 블룸 필터, 세 개의 해시 함수 H = {H1, H2, H3}:

```
배열 B:
  초기화:
       인덱스 0  1  2  3  4  5  6  7  8  9
       값     0  0  0  0  0  0  0  0  0  0

  요소 a 삽입, H(a) = (2, 5, 6)
       인덱스 0  1  2  3  4  5  6  7  8  9
       값     0  0  1  0  0  1  1  0  0  0

  요소 b 삽입, H(b) = (1, 5, 8)
       인덱스 0  1  2  3  4  5  6  7  8  9
       값     0  1  1  0  0  1  1  0  1  0

  요소 c 쿼리
  H(c) = (5, 8, 9) => c는 멤버 아님 (B[9]=0이므로)

  요소 d 쿼리
  H(d) = (2, 5, 8) => d는 멤버 (거짓 양성)

  요소 e 쿼리
  H(e) = (1, 2, 6) => e는 멤버 (거짓 양성)

  요소 f 쿼리
  H(f) = (2, 5, 6) => f는 멤버 (양성)
```

### Python에서 블룸 필터

```python
# 커스텀 설정으로 BloomFilter 인스턴스화
>>> from bloom_filter import BloomFilter
>>> bloom = BloomFilter(max_elements=100000, error_rate=0.01)

# 블룸 필터가 키를 본 적이 있는지 테스트
>>> "test-key" in bloom
False

# 키를 본 것으로 표시
>>> bloom.add("test-key")

# 다시 확인
>>> "test-key" in bloom
True
```

### PySpark에서 블룸 필터 사용

R=RDD(K, V)와 S=RDD(K, W)를 조인한다고 가정합니다:
- count(R) = 1,000,000,000 (큰 데이터셋)
- count(S) = 10,000,000 (작은 데이터셋)

**구현 단계:**

**단계 1: 블룸 필터 구축**
```python
# 작은 릴레이션/테이블을 사용하여 블룸 필터 구축
# BloomFilter 인스턴스 초기화 후 BloomFilter.add()로 데이터 구조 구축
the_bloom_filter = BloomFilter(max_elements=..., error_rate=...)
for element in S:
    the_bloom_filter.add(element.key)
```

**단계 2: 블룸 필터 브로드캐스트**
```python
# 모든 워커 노드에 블룸 필터 브로드캐스트
sc = spark.sparkContext
broadcasted_bloom_filter = sc.broadcast(the_bloom_filter)
```

**단계 3: 매퍼에서 브로드캐스트된 객체 사용**
```python
# e는 R(k, b)의 요소
def bloom_filter_function(e):
    # 블룸 필터 복사본 가져오기
    the_bloom_filter = broadcasted_bloom_filter.value
    # 요소 e에 대해 블룸 필터 사용
    key = e[0]
    if key in the_bloom_filter:
        return True
    else:
        return False

# R=RDD[(K, V)]에서 블룸 필터 함수 사용
# 키가 S=RDD[(K, W)]에 있는 경우에만 요소 유지
joined = R.filter(bloom_filter_function)
```

---

## 요약 (Summary)

이 장에서는 **조인 연산의 비용을 최적화**하는 것이 필수적인 상황에서 사용할 수 있는 디자인 패턴을 소개했습니다.

**다룬 내용:**

1. **MapReduce에서 조인 구현**: 조인이 MapReduce 패러다임에서 어떻게 구현되는지 설명

2. **맵-사이드 조인**: 
   - 조인 연산을 딕셔너리 조회 연산이 있는 간단한 매퍼로 축소
   - 실제 `join()` 함수를 피함
   - 리듀스 단계로 데이터를 셔플할 필요성 완전히 제거

3. **블룸 필터를 사용한 조인**: 
   - 필터 연산으로 조인을 사용하는 것에 대한 더 효율적인 대안
   - 블룸 필터를 사용하여 조인 연산이 초래하는 셔플을 피할 수 있음

다음 장에서는 **피처 엔지니어링**을 위한 디자인 패턴을 살펴보며 책을 마무리합니다.
