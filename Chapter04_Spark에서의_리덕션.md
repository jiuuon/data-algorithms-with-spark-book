# Chapter 4: Spark에서의 리덕션 (Reductions in Spark)

이 장에서는 Spark에서 RDD에 대한 리덕션 변환에 초점을 맞춥니다. 특히 Spark의 많은 연산에 필요한 일반적인 데이터 추상화인 (key, value) 쌍의 RDD를 다룰 것입니다. 데이터를 (key, value) 형태로 만들기 위해 일부 초기 ETL 작업이 필요할 수 있지만, 페어 RDD를 사용하면 값 집합에 대해 원하는 모든 집계를 수행할 수 있습니다.

Spark는 여러 강력한 리덕션 변환과 액션을 지원합니다. 가장 중요한 리덕션 변환은 다음과 같습니다:

- `reduceByKey()`
- `combineByKey()`
- `groupByKey()`
- `aggregateByKey()`

모든 `*ByKey()` 변환은 소스 RDD[(K, V)]를 받아 대상 RDD[(K, C)]를 생성합니다(`reduceByKey()`와 같은 일부 변환의 경우 V와 C는 동일합니다). 이러한 변환의 기능은 주어진 키의 모든 값을 줄이는 것입니다(모든 고유 키에 대해). 예를 들어:

- 모든 값의 평균
- 모든 값의 합계와 개수
- 모든 값의 최빈값과 중앙값
- 모든 값의 표준 편차

> **리덕션 변환 선택**
> 매퍼 변환과 마찬가지로 작업에 적합한 도구를 선택하는 것이 중요합니다. 일부 리덕션 연산(예: 중앙값 찾기)의 경우 리듀서는 동시에 모든 값에 액세스해야 합니다. 합계나 개수 찾기와 같은 다른 연산의 경우에는 그렇지 않습니다. 키별 값의 중앙값을 찾으려면 `groupByKey()`가 좋은 선택이지만, 키에 많은 값이 있는 경우(OOM 문제를 일으킬 수 있음) 이 변환은 잘 작동하지 않습니다. 반면에 모든 값의 합계나 개수를 찾으려면 `reduceByKey()`가 좋은 선택일 수 있습니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 페어 RDD 생성 (Creating Pair RDDs)

키와 관련 값의 집합이 주어지면 리덕션 변환은 알고리즘(값의 합계, 값의 중앙값 등)을 사용하여 각 키의 값을 줄입니다. 따라서 이 장에서 제시하는 리덕션 변환은 (key, value) 쌍에서 작동합니다.

### 컬렉션에서 페어 RDD 생성

```python
>>> key_value = [('A', 2), ('A', 4), ('B', 5), ('B', 7)]
>>> pair_rdd = spark.sparkContext.parallelize(key_value)
>>> pair_rdd.collect()
[('A', 2), ('A', 4), ('B', 5), ('B', 7)]
>>> pair_rdd.count()
4
>>> hashmap = pair_rdd.collectAsMap()
>>> hashmap
{'A': 4, 'B': 7}
```

**참고**: `collectAsMap()`은 동일한 키에 대해 마지막 값만 유지합니다.

### map()을 사용한 페어 RDD 생성

날씨 관련 데이터가 있고 (city_id, temperature) 쌍을 만들려고 한다고 가정합니다:

입력 형식:
```
<city_id><,><latitude><,><longitude><,><temperature>
```

```python
def create_key_value(rec):
    tokens = rec.split(",")
    city_id = tokens[0]
    temperature = float(tokens[3])
    return (city_id, temperature)

input_path = "/path/to/temperature/data"
rdd = spark.sparkContext.textFile(input_path)
pair_rdd = rdd.map(create_key_value)
```

---

## 리덕션 변환 (Reduction Transformations)

리덕션 변환은 대량의 값 배치(예: 숫자 목록)에서 더 작은 것으로 데이터 크기를 줄입니다.

리덕션의 예:
- 모든 값의 합계와 평균 찾기
- 모든 값의 최빈값, 중앙값 찾기
- 모든 값의 표준 편차 계산
- 모든 값의 (min, max, count) 찾기
- 모든 값의 상위 10개 찾기

*그림 4-1. 단일 파티션에서의 덧셈 리덕션*

```
[47, 11, 42, 13] → 47 + 11 + 42 + 13 → 113
```

*그림 4-2. 두 파티션에 대한 덧셈 리덕션*

```
Partition-1: [7, 3, 11] → 21
Partition-2: [4, 2, 12] → 18
Final: 21 + 18 → 39
```

### 리듀서의 개념

리듀서는 객체 집합(예: 숫자, 문자열 또는 목록)을 단일 값으로 변환하는 데 사용됩니다:

```
(key1, [1, 2, 3]) → (key1, 6)   # 합계
(key2, [40, 50, 60, 70, 80]) → (key2, 300)   # 합계
(key3, [8]) → (key3, 8)   # 단일 값
```

또는 (key, pair) 형태로 (합계, 개수)를 리듀스할 수 있습니다:

```
(key1, (6, 3))    # 합계=6, 개수=3
(key2, (300, 5))  # 합계=300, 개수=5
(key3, (8, 1))    # 합계=8, 개수=1
```

---

## Spark의 리덕션 변환

**표 4-1. Spark의 리덕션 변환**

| 변환 | 설명 |
|------|------|
| `aggregateByKey()` | 주어진 결합 함수와 중립 "제로 값"을 사용하여 각 키의 값을 집계 |
| `combineByKey()` | 사용자 정의 집계 함수 집합을 사용하여 각 키의 요소를 결합하는 일반 함수 |
| `countByKey()` | 각 키의 요소 수를 계산하고 결과를 딕셔너리로 마스터에 반환 |
| `foldByKey()` | 결합적 함수와 중립 "제로 값"을 사용하여 각 키의 값을 병합 |
| `groupByKey()` | RDD의 각 키에 대한 값을 단일 시퀀스로 그룹화 |
| `reduceByKey()` | 결합적이고 교환적인 리듀스 함수를 사용하여 각 키의 값을 병합 |
| `sortByKey()` | 키별로 RDD를 정렬하여 각 파티션에 정렬된 요소 범위가 포함되도록 함 |

*그림 4-3. groupByKey() 변환*

```
소스 RDD: [('A', 2), ('B', 4), ('A', 6), ('B', 8), ('C', 5), ('A', 10), ('P', 20)]
    ↓ groupByKey()
대상 RDD: [('A', [2, 6, 10]), ('B', [4, 8]), ('C', [5]), ('P', [20])]
```

> **참고**: Spark 리덕션은 기본적으로 리듀스된 값을 정렬하지 않습니다. 예를 들어, 키 B에 대한 리듀스된 값은 [4, 8] 또는 [8, 4]일 수 있습니다.

---

## 간단한 워밍업 예제

다음 (K, V) 쌍 목록이 있다고 가정합니다:

```python
data = [
    ('alex', 2), ('alex', 4), ('alex', 8),
    ('jane', 3), ('jane', 7),
    ('rafa', 1), ('rafa', 3), ('rafa', 5), ('rafa', 6),
    ('clint', 9)
]
key_value_pairs = spark.sparkContext.parallelize(data)
```

키별로 값을 합산하려면 결과는 다음과 같아야 합니다:

```python
[('alex', 14), ('jane', 10), ('rafa', 15), ('clint', 9)]

# 계산:
# alex: 14 = 2+4+8
# jane: 10 = 3+7
# rafa: 15 = 1+3+5+6
# clint: 9 (단일 값)
```

### reduceByKey()로 해결

```python
# 람다 표현식 사용
sum_per_key = key_value_pairs.reduceByKey(lambda a, b: a+b)
sum_per_key.collect()
# [('jane', 10), ('rafa', 15), ('alex', 14), ('clint', 9)]

# 또는 add 함수 사용
from operator import add
sum_per_key = key_value_pairs.reduceByKey(add)
```

`reduceByKey()`를 사용한 값 더하기는 최적화된 솔루션입니다. 집계가 모든 파티션의 최종 집계 전에 파티션 수준에서 발생하기 때문입니다.

### groupByKey()로 해결

```python
sum_per_key = key_value_pairs \
    .groupByKey() \
    .mapValues(lambda values: sum(values))
sum_per_key.collect()
# [('jane', 10), ('rafa', 15), ('alex', 14), ('clint', 9)]
```

**주의**: 이 솔루션은 리듀서 노드로 많은 데이터를 이동해야 하므로 성능이 좋지 않습니다.

### aggregateByKey()로 해결

```python
# zero_value -> C
# seq_func: (C, V) -> C
# comb_func: (C, C) -> C

sum_per_key = key_value_pairs.aggregateByKey(
    0,                              # zero_value
    (lambda C, V: C+V),             # seq_func (파티션 내)
    (lambda C1, C2: C1+C2)          # comb_func (파티션 간)
)
sum_per_key.collect()
# [('jane', 10), ('rafa', 15), ('alex', 14), ('clint', 9)]
```

### combineByKey()로 해결

```python
sum_per_key = key_value_pairs.combineByKey(
    (lambda v: v),                  # create_combiner: V -> C
    (lambda C, v: C+v),             # merge_value: (C, V) -> C
    (lambda C1, C2: C1+C2)          # merge_combiners: (C, C) -> C
)
sum_per_key.collect()
# [('jane', 10), ('rafa', 15), ('alex', 14), ('clint', 9)]
```

### combineByKey()로 평균 구하기

```python
# C = (sum, count)
sum_count_per_key = key_value_pairs.combineByKey(
    (lambda v: (v, 1)),                           # create_combiner
    (lambda C, v: (C[0]+v, C[1]+1)),              # merge_value
    (lambda C1, C2: (C1[0]+C2[0], C1[1]+C2[1]))   # merge_combiners
)
mean_per_key = sum_count_per_key.mapValues(lambda C: C[0]/C[1])
```

*그림 4-4. combineByKey() 변환 예제*

```
P1: ('A', 2), ('B', 4), ('A', 6)
P2: ('A', 10), ('B', 8)
P3: ('B', 5), ('A', 3)

Step 1 - create_combiner (각 파티션에서 키를 처음 만날 때):
  P1: A → (2, 1), B → (4, 1)
  P2: A → (10, 1), B → (8, 1)
  P3: B → (5, 1), A → (3, 1)

Step 2 - merge_value (같은 파티션에서 같은 키의 다른 값):
  P1: A → (2+6, 1+1) = (8, 2)

Step 3 - merge_combiners (파티션 간 병합):
  A: (8, 2) + (10, 1) + (3, 1) = (21, 4) → 평균 = 5.25
  B: (4, 1) + (8, 1) + (5, 1) = (17, 3) → 평균 = 5.67
```

---

## 모노이드란? (What Is a Monoid?)

모노이드는 효율적인 MapReduce 알고리즘을 작성하기 위한 유용한 설계 원칙입니다. 모노이드를 이해하지 못하면 의미적으로 올바른 결과를 생성하지 않는 리듀서 알고리즘을 작성할 수 있습니다. 리듀서가 모노이드이면 분산 환경에서 올바른 출력을 생성하는 것이 보장됩니다.

### 모노이드의 정의

모노이드 M = (T, f, Zero)는:

- T: 데이터 타입
- f(): 이항 연산: f: (T, T) -> T
- Zero: T의 인스턴스 (항등 요소)

다음 속성이 만족되어야 합니다:

1. **이항 연산**: f: (T, T) -> T
2. **중립 요소**: f(Zero, a) = a, f(a, Zero) = a
3. **결합성**: f(f(a, b), c) = f(a, f(b, c))

### 모노이드 예제

| 연산 | 타입 | Zero | 결합성 |
|------|------|------|--------|
| 덧셈 | 정수 | 0 | ((a + b) + c) = (a + (b + c)) ✓ |
| 곱셈 | 정수 | 1 | ((a * b) * c) = (a * (b * c)) ✓ |
| 문자열 연결 | String | "" | (a + (b + c)) = ((a + b) + c) ✓ |
| 리스트 연결 | List | [] | List(a,b) + List(c,d) = List(a,b,c,d) ✓ |
| 집합 합집합 | Set | {} | S + {} = S, {} + S = S ✓ |

### 비모노이드 예제

| 연산 | 반례 |
|------|------|
| 평균 함수 | mean(mean(a,b),c) != mean(a, mean(b,c)) |
| 뺄셈 | ((a - b) - c) != (a - (b - c)) |
| 나눗셈 | ((a / b) / c) != (a / (b / c)) |
| 최빈값 함수 | mode(mode(a,b),c) != mode(a, mode(b,c)) |
| 중앙값 함수 | median(median(a,b),c) != median(a, median(b,c)) |

### 평균이 모노이드가 아닌 증명

```python
mean(10, mean(30, 50)) != mean(mean(10, 30), 50)

# 계산:
mean(10, mean(30, 50))
   = mean(10, 40)
   = 25

mean(mean(10, 30), 50)
   = mean(20, 50)
   = 35

# 25 != 35 → 모노이드 아님!
```

### 잘못된 평균 계산

```python
# RDD[(String, Integer)]가 주어졌을 때
# 잘못된 리덕션 (작동하지 않음!)
avg_by_key = rdd.reduceByKey(lambda x, y: (x+y)/2)
```

예: {("A", 1), ("A", 2), ("A", 3)}에서:
- Partition 1: ("A", 1), ("A", 2) → ("A", 1.5)
- Partition 2: ("A", 3) → ("A", 3.0)
- 최종: (1.5 + 3.0) / 2 = 2.25 ❌ (정답은 2.0)

### 올바른 평균 계산 (모노이드 사용)

```python
# (sum, count) 쌍을 사용하면 모노이드가 됨
mean(1, 2, 3, 4, 5, 6)
  = mean(pair(1+2+3, 3), pair(4+5, 2), pair(6, 1))
  = mean(pair(6, 3), pair(9, 2), pair(6, 1))
  = mean(pair(6+9+6, 3+2+1))
  = mean(pair(21, 6))
  = 21 / 6 = 3.5 ✓ (정답)
```

---

## 영화 문제 (The Movie Problem)

### 문제 정의

사용자, 영화, 평점(1~5 범위) 집합이 주어졌을 때, 사용자별 모든 영화의 평균 평점을 찾고자 합니다.

예를 들어, userID=100인 사용자가 4개의 영화를 평가했다면:

```
(100, "Lion King", 4.0)
(100, "Crash", 3.0)
(100, "Dead Man Walking", 3.5)
(100, "The Godfather", 4.5)
```

출력:
```
(100, 3.75)
# 3.75 = (4.0 + 3.0 + 3.5 + 4.5) / 4
```

### 입력 데이터

MovieLens 데이터셋의 ratings.csv 파일 사용:

```
<userId><,><movieId><,><rating><,><timestamp>

예:
1,169,2.5,1204927694
1,2471,3.0,1204927438
1,48516,5.0,1204927435
```

### (sum, count) 쌍이 모노이드임을 증명

Zero = (0.0, 0)으로 설정하면:

**중립성:**
```
f(A, Zero) = A
f((sum, count), (0.0, 0))
  = (sum+0.0, count+0)
  = (sum, count)
  = A ✓
```

**교환성:**
```
f(A, B) = f(B, A)
f((sum1, count1), (sum2, count2))
  = (sum1+sum2, count1+count2)
  = (sum2+sum1, count2+count1)
  = f(B, A) ✓
```

**결합성:**
```
f(f(A, B), C) = f(A, f(B, C))
f(f((s1,c1), (s2,c2)), (s3,c3))
  = f((s1+s2, c1+c2), (s3, c3))
  = (s1+s2+s3, c1+c2+c3)
  = f((s1,c1), (s2+s3, c2+c3))
  = f(A, f(B, C)) ✓
```

### aggregateByKey() 변환 이해

*그림 4-5. aggregateByKey() with zero-value=(0, 0)*

```
Partition 1: ('A', 10), ('B', 5)
Partition 2: ('A', 20), ('A', 30)

zero_value = (0, 0) # (sum, count)

Step 1 - 파티션별 집계:
  P1: A → (0+10, 0+1) = (10, 1)
      B → (0+5, 0+1) = (5, 1)
  P2: A → (0+20, 0+1) = (20, 1) → (20+30, 1+1) = (50, 2)

Step 2 - 파티션 간 결합:
  A: (10, 1) + (50, 2) = (60, 3) → 평균 = 20.0
  B: (5, 1) → 평균 = 5.0
```

*그림 4-6. aggregateByKey() with zero-value=(10, 20)*

**주의**: zero_value는 키당, 파티션당 적용됩니다. 키 X가 N개의 파티션에 있으면 zero_value가 N번 적용됩니다.

### 첫 번째 솔루션: aggregateByKey()

```python
# 레코드를 (userID, rating) 쌍으로 변환하는 함수
def create_pair(rating_record):
    tokens = rating_record.split(",")
    userID = tokens[0]
    rating = float(tokens[2])
    return (userID, rating)

# 테스트
key_value_1 = create_pair("3,2394,4.0,920586920")
print(key_value_1)
# ('3', 4.0)

# PySpark 솔루션
ratings_path = "/tmp/movielens/ratings.csv.no.header"
rdd = spark.sparkContext.textFile(ratings_path)
ratings = rdd.map(lambda rec: create_pair(rec))
ratings.count()
# 22884377

# C = (sum-of-ratings, count-of-ratings)
# zero_value -> C = (0.0, 0)
# seq_func: (C, V) -> C
# comb_func: (C, C) -> C
sum_count = ratings.aggregateByKey(
    (0.0, 0),                                      # zero_value
    (lambda C, V: (C[0]+V, C[1]+1)),               # seq_func
    (lambda C1, C2: (C1[0]+C2[0], C1[1]+C2[1]))    # comb_func
)

sum_count.take(3)
# [('145757', (148.0, 50)),
#  ('244330', (36.0, 17)),
#  ('180162', (1882.0, 489))]

# 평균 계산
average_rating = sum_count.mapValues(lambda x: (x[0]/x[1]))
average_rating.take(3)
# [('145757', 2.96),
#  ('244330', 2.12),
#  ('180162', 3.85)]
```

### 두 번째 솔루션: groupByKey()

```python
def create_pair(rating_record):
    tokens = rating_record.split(",")
    return (tokens[0], float(tokens[2]))

ratings_path = "/tmp/movielens/ratings.csv.no.header"
rdd = spark.sparkContext.textFile(ratings_path)
ratings = rdd.map(lambda rec: create_pair(rec))

# groupByKey()로 평점 그룹화
ratings_grouped = ratings.groupByKey()
ratings_grouped.count()
# 247753

ratings_grouped.take(3)
# [('145757', <ResultIterable object>),
#  ('244330', <ResultIterable object>),
#  ('180162', <ResultIterable object>)]

# 디버깅용: ResultIterable을 리스트로 변환
ratings_grouped.mapValues(lambda x: list(x)).take(1)
# [('145757', [2.0, 3.5, ..., 3.5, 1.0])]

# 평균 계산
average_rating = ratings_grouped.mapValues(lambda x: sum(x)/len(x))
average_rating.take(3)
# [('145757', 2.96),
#  ('244330', 2.12),
#  ('180162', 3.85)]
```

> **groupByKey() 사용 시 주의**
> `groupByKey()` 연산은 매우 비용이 많이 들 수 있습니다. 합계나 평균과 같은 집계를 수행하기 위해 많은 수의 값을 그룹화하는 경우, `combineByKey()`, `aggregateByKey()`, 또는 `reduceByKey()`를 사용하면 훨씬 더 나은 확장성과 성능을 제공합니다.

### 세 번째 솔루션: reduceByKey()

```python
# (userID, (rating, 1)) 쌍 생성
def create_combined_pair(rating_record):
    tokens = rating_record.split(",")
    userID = tokens[0]
    rating = float(tokens[2])
    return (userID, (rating, 1))

ratings_path = "/tmp/movielens/ratings.csv.no.header"
rdd = spark.sparkContext.textFile(ratings_path)
ratings = rdd.map(lambda rec: create_combined_pair(rec))

ratings.take(3)
# [('1', (2.5, 1)),
#  ('1', (3.0, 1)),
#  ('1', (5.0, 1))]

# reduceByKey()로 합계와 개수 집계
# x = (rating1, count1)
# y = (rating2, count2)
sum_and_count = ratings.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))
sum_and_count.take(3)
# [('145757', (148.0, 50)),
#  ('244330', (36.0, 17)),
#  ('180162', (1882.0, 489))]

# 평균 계산
avgRating = sum_and_count.mapValues(lambda x: x[0] / x[1])
avgRating.take(3)
# [('145757', 2.96),
#  ('244330', 2.12),
#  ('180162', 3.85)]
```

### 네 번째 솔루션: combineByKey()

```python
def create_pair(rating_record):
    tokens = rating_record.split(",")
    return (tokens[0], float(tokens[2]))

ratings_path = "/tmp/movielens/ratings.csv.no.header"
rdd = spark.sparkContext.textFile(ratings_path)
ratings = rdd.map(lambda rec: create_pair(rec))

# combineByKey()로 평점 집계
# v: 단일 평점
# C: (sum, count)
sum_count = ratings.combineByKey(
    (lambda v: (v, 1)),                           # create_combiner: V -> C
    (lambda C, v: (C[0]+v, C[1]+1)),              # merge_value: (C, V) -> C
    (lambda C1, C2: (C1[0]+C2[0], C1[1]+C2[1]))   # merge_combiners: (C, C) -> C
)

sum_count.take(3)
# [('145757', (148.0, 50)),
#  ('244330', (36.0, 17)),
#  ('180162', (1882.0, 489))]

# 평균 계산
average_rating = sum_count.mapValues(lambda x: (x[0] / x[1]))
average_rating.take(3)
# [('145757', 2.96),
#  ('244330', 2.12),
#  ('180162', 3.85)]
```

---

## 셔플 단계 (The Shuffle Step in Reductions)

모든 매퍼가 (key, value) 쌍을 내보낸 후 정렬 및 셔플 단계가 발생합니다. 이 단계는 맵 단계의 출력을 키별로 그룹화(정렬)하고 결과를 리듀서로 보냅니다.

셔플링은 파티션 간에 데이터를 재분배하는 프로세스입니다. JVM 프로세스 간에, 또는 별도의 서버에 있는 실행기 간에 데이터가 이동할 수 있습니다.

*그림 4-7. Spark의 셔플 개념*

```python
# 간단한 단어 수 예제
rdd = spark.sparkContext.textFile("input.txt", 5) \
   .flatMap(lambda line: line.split(" ")) \
   .map(lambda word: (word, 1)) \
   .reduceByKey(lambda a, b: a + b, 3) \
   .collect()

# 5개 파티션으로 읽기
# reduceByKey()는 3개 파티션 생성
```

### groupByKey()의 셔플 단계

*그림 4-8. groupByKey()의 셔플 단계*

```
Partition 1: (A, 1), (B, 1), (A, 1)
Partition 2: (A, 1), (B, 1)
Partition 3: (B, 1), (A, 1)

    ↓ 셔플 (값 병합 없음)

Reducer 1: A → [1, 1, 1, 1]
Reducer 2: B → [1, 1, 1]

    ↓ mapValues()

결과: (A, 4), (B, 3)
```

`groupByKey()`는 값을 병합하지 않으므로 많은 양의 데이터가 네트워크를 통해 이동해야 합니다.

### reduceByKey()의 셔플 단계

*그림 4-9. reduceByKey()의 셔플 단계*

```
Partition 1: (A, 1), (B, 1), (A, 1)
    ↓ 로컬 병합
    (A, 2), (B, 1)

Partition 2: (A, 1), (B, 1)
    ↓ 로컬 병합
    (A, 1), (B, 1)

Partition 3: (B, 1), (A, 1)
    ↓ 로컬 병합
    (A, 1), (B, 1)

    ↓ 셔플 (이미 병합된 데이터)

Reducer 1: A → 2 + 1 + 1 = 4
Reducer 2: B → 1 + 1 + 1 = 3

결과: (A, 4), (B, 3)
```

`reduceByKey()`는 각 파티션에서 먼저 데이터를 병합하므로 네트워크를 통해 전송되는 데이터 양이 줄어듭니다.

---

## 요약 (Summary)

이 장에서는 Spark의 리덕션 변환을 소개하고 가장 일반적으로 사용되는 변환들의 여러 솔루션을 제시했습니다.

**표 4-2. Spark 리덕션 비교**

| 리덕션 | 소스 RDD | 대상 RDD | 특징 |
|--------|----------|----------|------|
| `reduceByKey()` | RDD[(K, V)] | RDD[(K, V)] | 가장 효율적, V 타입 유지 |
| `groupByKey()` | RDD[(K, V)] | RDD[(K, [V])] | 모든 값 필요 시, 성능 주의 |
| `aggregateByKey()` | RDD[(K, V)] | RDD[(K, C)] | zero_value 제공, 계산 집계에 적합 |
| `combineByKey()` | RDD[(K, V)] | RDD[(K, C)] | 가장 범용적, 타입 변환 가능 |

**핵심 포인트:**

1. **reduceByKey() vs groupByKey()**: 가능하면 `reduceByKey()` 사용. 셔플 단계에서 로컬 병합을 수행하여 더 효율적

2. **모노이드**: 리듀서 함수가 결합적이고 교환적인지 확인. 그렇지 않으면 잘못된 결과 발생

3. **평균 계산**: mean() 함수는 모노이드가 아니므로 (sum, count) 쌍으로 변환 필요

4. **combineByKey()**: 입력 타입과 출력 타입이 다를 때 사용. 가장 유연한 리덕션 변환

5. **성능**: 대용량 데이터의 경우 `reduceByKey()`와 `combineByKey()`가 `groupByKey()`보다 더 잘 확장됨
B, 1)

Partition 3: (B, 1), (A, 1)
    ↓ 로컬 병합
    (B, 1), (A, 1)

    ↓ 셔플 (이미 병합된 값)

Reducer 1: A → (2, 1, 1) → 4
Reducer 2: B → (1, 1, 1) → 3

결과: (A, 4), (B, 3)
```

`reduceByKey()`를 사용하면 `mapValues()`를 호출하여 최종 원하는 출력을 생성할 필요가 없습니다. 일반적으로 `groupByKey()`와 `mapValues()`를 사용하는 것과 동등하지만 네트워크를 통해 전송되는 데이터 양이 줄어들어 훨씬 더 효율적이고 성능이 좋은 솔루션입니다.

---

## 요약 (Summary)

이 장에서는 Spark의 리덕션 변환을 소개하고 가장 일반적으로 사용되는 이러한 변환(`reduceByKey()`, `aggregateByKey()`, `combineByKey()`, `groupByKey()`)으로 실제 데이터 문제에 대한 여러 솔루션을 제시했습니다. 보시다시피 동일한 데이터 문제를 해결하는 방법은 여러 가지가 있지만 모두 동일한 성능을 갖지는 않습니다.

**표 4-2. Spark 리덕션 비교**

| 리덕션 | 소스 RDD | 대상 RDD |
|--------|----------|----------|
| `reduceByKey()` | RDD[(K, V)] | RDD[(K, V)] |
| `groupByKey()` | RDD[(K, V)] | RDD[(K, [V])] |
| `aggregateByKey()` | RDD[(K, V)] | RDD[(K, C)] |
| `combineByKey()` | RDD[(K, V)] | RDD[(K, C)] |

**참고**: V와 C는 다른 데이터 타입일 수 있습니다.

일부 리덕션 변환(예: `reduceByKey()` 및 `combineByKey()`)이 `groupByKey()`보다 선호된다는 것을 배웠습니다. `groupByKey()`의 셔플 단계가 더 비용이 많이 들기 때문입니다. 가능하면 `groupByKey()` 대신 `reduceByKey()`를 사용하거나 요소를 결합하지만 반환 타입이 입력 값 타입과 다를 때 `combineByKey()`를 사용해야 합니다. 전반적으로 대량의 데이터에 대해 `reduceByKey()`와 `combineByKey()`는 `groupByKey()`보다 더 잘 수행되고 확장됩니다.

`aggregateByKey()` 변환은 합계, 평균, 분산 등을 찾는 것과 같은 계산을 포함하는 키별 집계에 더 적합합니다. 여기서 중요한 고려 사항은 맵 사이드 결합에 소비되는 추가 계산이 다른 워커 노드와 드라이버로 보내는 데이터 양을 줄일 수 있다는 것입니다.

다음 장에서는 데이터 파티셔닝을 다룰 것입니다.
