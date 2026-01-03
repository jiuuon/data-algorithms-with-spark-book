# Chapter 10: 실용적 데이터 디자인 패턴 (Practical Data Design Patterns)

이 장의 목표는 일반적인 데이터 문제를 해결하는 데 유용한 **실용적인 데이터 디자인 패턴**을 소개하는 것입니다. 빅데이터 솔루션에서 사용되고 프로덕션 환경에 배포되는 실제 디자인 패턴에 집중합니다.

이전 장과 마찬가지로 각 패턴의 사용을 설명하기 위해 간단한 예제를 제공하고 Spark의 변환을 사용하여 구현하는 방법을 보여줍니다. 또한 리덕션 변환을 더 잘 이해하는 데 도움이 되도록 **모노이드** 개념에 대해 더 자세히 다룹니다.

> **참고**: 디자인 패턴을 채택하고 사용할 때 만능은 없습니다. 모든 패턴은 프로덕션 환경과 유사한 환경에서 실제 데이터를 사용하여 성능과 확장성을 테스트해야 합니다.

## 다루는 디자인 패턴

- **In-mapper combining** (인-매퍼 결합)
- **Top-10** (상위 10개)
- **MinMax** (최소/최대)
- **The composite pattern/monoids** (복합 패턴/모노이드)
- **Binning** (비닝)
- **Sorting** (정렬)

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## In-Mapper Combining (인-매퍼 결합)

MapReduce 패러다임에서 **컴바이너**(세미-리듀서라고도 함)는 각 워커에서 로컬로 실행되어 네트워크를 통해 리듀서로 전송되기 전에 데이터를 집계하는 프로세스입니다. Hadoop과 같은 프레임워크에서 이것은 일반적으로 선택적 로컬 최적화로 간주됩니다.

**인-매퍼 컴바이너**는 매퍼에서 각 (key, value) 쌍을 받을 때 로컬 디스크에 모두 쓴 다음 키별로 값을 집계하는 대신 **메모리에서 집계를 수행**하여 추가 최적화를 수행합니다. (Spark는 모든 처리를 메모리에서 수행하므로 기본적으로 이렇게 작동합니다.)

### 기본 개념

인-매퍼 결합 디자인 패턴의 목표는 매퍼가 출력을 가능한 한 효율적으로 결합하고 요약하여 정렬 및 셔플과 리듀서(예: `reduceByKey()` 또는 `groupByKey()`)가 처리할 중간 (key, value) 쌍을 더 적게 내보내는 것입니다.

**예제**: 고전적인 단어 수 문제

입력 레코드:
```
"fox jumped and fox jumped again fox"
```

**인-매퍼 결합 없이** 생성되는 (key, value) 쌍:
```
(fox, 1)
(jumped, 1)
(and, 1)
(fox, 1)
(jumped, 1)
(again, 1)
(fox, 1)
```

문제: 매우 큰 데이터셋의 경우 이 접근 방식은 엄청난 수의 (word, 1) 쌍을 생성하여 비효율적이고 클러스터 네트워크를 너무 바쁘게 만듭니다.

**인-매퍼 결합 사용 시** 출력:
```
(fox, 3)
(jumped, 2)
(and, 1)
(again, 1)
```

이 디자인 패턴은 훨씬 적은 중간 (key, value) 쌍을 생성하여 **성능을 크게 향상**시킵니다.

### 세 가지 솔루션 비교

문서 집합에서 문자 빈도를 세는 문제를 통해 세 가지 솔루션을 비교합니다:

1. **기본 MapReduce 알고리즘**
2. **레코드당 인-매퍼 결합**
3. **파티션당 인-매퍼 결합**

---

### 솔루션 1: 기본 MapReduce 알고리즘

*그림 10-1. 문자 수: 기본 MapReduce 알고리즘*

```python
def mapper(rec):
    words = rec.lower().split()
    pairs = []
    for word in words:
        for c in word:
            pairs.append((c, 1))
    return pairs

# 간소화된 버전
def mapper(rec):
    words = rec.lower().split()
    pairs = [(c, 1) for word in words for c in word]
    return pairs

# 사용
rdd = spark.sparkContext.textFile("/dir/input")
pairs = rdd.flatMap(mapper)
frequencies = pairs.reduceByKey(lambda a, b: a+b)
```

**문제점**: 대용량 데이터셋의 경우 많은 수의 (key, value) 쌍을 내보내어 네트워크에 과부하를 주고 정렬 및 셔플 단계가 느려집니다.

---

### 솔루션 2: 레코드당 인-매퍼 결합

레코드당 로컬 집계 솔루션이라고도 합니다. 주어진 입력 레코드 내에서 각 문자의 빈도를 집계한 후 (key, value) 쌍을 내보냅니다.

**입력 레코드 예:**
```
foxy fox jumped over fence
```

**내보내는 (key, value) 쌍:**
```
(o, 3)   (m, 1)   (v, 1)
(x, 2)   (p, 1)   (r, 1)
(y, 1)   (e, 4)   (n, 1)
(j, 1)   (d, 1)   (c, 1)
```

**PySpark 솔루션:**

```python
import collections

def local_aggregator(record):
    hashmap = collections.defaultdict(int)
    words = record.lower().split()
    for word in words:
        for c in word:
            hashmap[c] += 1
    
    pairs = [(k, v) for k, v in hashmap.items()]
    return pairs

# 사용
rdd = spark.sparkContext.textFile(input_path)
pairs = rdd.flatMap(local_aggregator)
frequencies = pairs.reduceByKey(lambda a, b: a+b)
```

**장점**: 첫 번째 솔루션보다 훨씬 적은 (key, value) 쌍을 내보냄

**잠재적 문제**: 매퍼당 딕셔너리를 인스턴스화하므로 매퍼가 많으면 OOM 오류가 발생할 수 있음

---

### 솔루션 3: 파티션당 인-매퍼 결합 (가장 효율적)

입력 레코드 대신 입력 데이터의 **파티션당**(수천 또는 수백만 개의 입력 레코드로 구성될 수 있음) 각 문자의 빈도를 집계합니다.

**입력 파티션 예:**
```
foxy fox jumped over fence
foxy fox jumped
foxy fox
```

**내보내는 (key, value) 쌍:**
```
(f, 7) (u, 2) (v, 1) (j, 2) (y, 3)
(o, 7) (m, 1) (r, 1) (d, 2) (e, 5)
(x, 6) (p, 2) (n, 1) (c, 1)
```

**PySpark 솔루션:**

```python
from collections import defaultdict

def inmapper_combiner(partition_iterator):
    hashmap = defaultdict(int)
    for record in partition_iterator:
        words = record.lower().split()
        for word in words:
            for c in word:
                hashmap[c] += 1
    
    pairs = [(k, v) for k, v in hashmap.items()]
    return pairs

# 사용
rdd = spark.sparkContext.textFile("/.../input")
pairs = rdd.mapPartitions(inmapper_combiner)
frequencies = pairs.reduceByKey(lambda a, b: a+b)
```

> **참고**: 해시 테이블의 크기에 주의해야 합니다. 문자 수 문제의 경우 고유 문자 수가 제한되어 있어 해시 테이블 크기가 매우 작으므로 성능 병목 현상의 위험이 없습니다.

### 인-매퍼 결합의 장단점

**장점:**
- 내보내는 (key, value) 쌍 수 크게 감소
- 정렬 및 셔플이 훨씬 적게 필요
- 컴바이너를 최적화 도구로 잘 활용
- 매우 잘 확장됨

**단점:**
- 구현이 더 어려움 (각 파티션 처리를 위한 커스텀 함수 필요)
- 기본 객체(매퍼 파티션당)가 더 무거움
- 기본 객체 크기 측면에서 근본적인 제한

---

## Top-10 (상위 10개)

상위 10개 목록을 만드는 것은 많은 데이터 집약적 작업에서 일반적인 작업입니다.

**예제 질문:**
- 지난 일/주/월 동안 가장 많이 방문한 상위 10개 URL은?
- 지난 일/주/월 동안 Amazon에서 가장 많이 구매한 상위 10개 항목은?
- 지난 일/주/월 동안 Google에서 가장 많이 검색한 상위 10개 쿼리는?
- 어제 Facebook에서 가장 좋아요를 많이 받은 상위 10개 항목은?

*그림 10-2. Top-10 디자인 패턴*

### SQL 솔루션

```sql
SELECT url, frequency
   FROM url_table
      ORDER BY frequency DESC
         LIMIT 10;
```

### Spark의 takeOrdered() 사용

```python
# 키로 정렬 (오름차순)
RDD.takeOrdered(N, key = lambda x: x[0])

# 키로 정렬 (내림차순)
RDD.takeOrdered(N, key = lambda x: -x[0])

# 값으로 정렬 (오름차순)
RDD.takeOrdered(N, key = lambda x: x[1])

# 값으로 정렬 (내림차순)
RDD.takeOrdered(N, key = lambda x: -x[1])
```

### Top-N 형식화

N을 0보다 큰 정수라 하고, L을 (T, Integer) 쌍의 리스트라 합니다. L의 요소는:

```
(Ki, Vi), i = 1, 2, ..., s
```

{sort(L)}를 빈도를 키로 사용하여 정렬된 리스트라 하면:

```
(Aj, Bj), 1 ≤ j ≤ S, B1 ≥ B2 ≥ ... ≥ Bs
```

리스트 L의 **top-N**은 다음과 같이 정의됩니다:

```
top-N(L) = (Aj, Bj), 1 ≤ j ≤ N, B1 ≥ B2 ≥ ... ≥ BN
```

### SortedDict 사용

Python의 `SortedDict`를 사용하여 Top-N을 구현합니다:

```python
from sortedcontainers import SortedDict
sd = SortedDict({10: 'a', 2: 'm', 3: 'z', 5: 'b', 6: 't', 100: 'd', 20: 's'})
# SortedDict({2: 'm', 3: 'z', 5: 'b', 6: 't', 10: 'a', 20: 's', 100: 'd'})

sd.popitem(0)  # 가장 작은 항목 제거
# (2, 'm')
```

### PySpark 솔루션

*그림 10-3. Top-10 디자인 패턴의 PySpark 구현*

`mapPartitions()` 변환을 사용하여 각 파티션에 대한 로컬 Top N을 찾고, 이를 단일 리듀서로 전달합니다.

```python
from sortedcontainers import SortedDict

def top10_design_pattern(partition_iterator):
    sd = SortedDict()
    for url, frequency in partition_iterator:
        sd[frequency] = url
        if (len(sd) > 10):
            sd.popitem(0)  # 가장 낮은 빈도 제거
    
    pairs = [(k, v) for k, v in sd.items()]
    return pairs

# 사용
pairs = [('url-1', 10), ('url-2', 8), ('url-3', 4), ...]
rdd = spark.sparkContext.parallelize(pairs)
top10 = rdd.mapPartitions(top10_design_pattern)
```

> **참고**: 5,000개의 파티션이 있다고 가정하면 각 매퍼는 10개의 (key, value) 쌍만 생성하므로 단일 리듀서는 50,000개의 레코드만 받게 됩니다. 이 정도의 데이터 양은 Spark 클러스터에서 성능 병목 현상을 일으킬 가능성이 낮습니다.

### Bottom 10 찾기

상위 10개 대신 하위 10개를 찾으려면 다음 코드를 변경합니다:

```python
# 상위 10
if (len(sd) > 10):
    sd.popitem(0)  # 가장 낮은 빈도 제거

# 하위 10
if (len(sd) > 10):
    sd.popitem(-1)  # 가장 높은 빈도 제거
```

### 파티션 수 설정

파티션 수를 계산하는 마법의 공식은 없지만, 좋은 경험 법칙은:

```
2 * num_executors * cores_per_executor
```

```python
# RDD 생성 시 파티션 수 설정
input_path = "/data/my_input_path"
desired_num_of_partitions = 16
rdd = spark.sparkContext.textFile(input_path, desired_num_of_partitions)

# 기존 RDD의 파티션 수 재설정
desired_number_of_partitions = 40
rdd2 = rdd.coalesce(desired_number_of_partitions)
```

---

## MinMax (최소/최대)

MinMax는 **수치 요약 디자인 패턴**입니다. 수십억 개의 숫자 집합이 주어지면 모든 숫자의 **최소값, 최대값, 개수**를 찾는 것이 목표입니다.

### 솔루션 1: 고전적 MapReduce (비효율적)

```python
# 내보내는 (key, value) 쌍
("min", number)
("max", number)
("count", 1)
```

**문제점**: 잠재적으로 수백만 개의 (key, value) 쌍을 네트워크를 통해 이동해야 하고, 세 개의 거대한 `Iterable<T>` 데이터 구조를 생성해야 합니다. 확장되지 않습니다.

### 솔루션 2: 정렬 (비효율적)

모든 숫자를 정렬한 다음 데이터셋의 top(max), bottom(min), count를 찾습니다. 대용량 데이터셋의 경우 정렬 시간이 너무 길 수 있습니다. 역시 확장되지 않습니다.

### 솔루션 3: Spark의 mapPartitions() (가장 효율적)

데이터를 N개의 청크(파티션)로 분할한 다음 Spark의 `mapPartitions()` 변환을 사용하여 각 파티션에서 세 개의 (key, value) 쌍을 내보냅니다:

```python
("min", minimum-number-in-partition)
("max", maximum-number-in-partition)
("count", count-of-numbers-in-partition)
```

*그림 10-4. MinMax 디자인 패턴의 PySpark 구현*

**입력 형식:**
```
<number><,><number><,><number>...
```

**샘플 레코드:**
```
10,345,24567,2,100,345,9000,765
2,34567,23,13,45678,900
```

**PySpark 솔루션:**

```python
def minmax(iterator):
    first_time = True
    
    for record in iterator:
        numbers = [int(n) for n in record.split(",")]
        if (first_time):
            local_min = min(numbers)
            local_max = max(numbers)
            local_count = len(numbers)
            first_time = False
        else:
            local_count += len(numbers)
            local_max = max(max(numbers), local_max)
            local_min = min(min(numbers), local_min)
    
    return [(local_min, local_max, local_count)]

# 사용
rdd = spark.sparkContext.textFile(input_path)
min_max_count = rdd.mapPartitions(minmax)
min_max_count_list = min_max_count.collect()
final_min_max_count = find_min_max_count(min_max_count_list)
```

### 빈 파티션 처리

```python
def minmax(iterator):
    try:
        first_record = next(iterator)
    except StopIteration:
        return [None]  # 빈 파티션의 경우 None 반환
    
    numbers = [int(n) for n in first_record.split(",")]
    local_min = min(numbers)
    local_max = max(numbers)
    local_count = len(numbers)
    
    for record in iterator:
        numbers = [int(n) for n in record.split(",")]
        local_count += len(numbers)
        local_max = max(max(numbers), local_max)
        local_min = min(min(numbers), local_min)
    
    return [(local_min, local_max, local_count)]
```

---

## 복합 패턴과 모노이드 (The Composite Pattern and Monoids)

**복합 패턴**은 객체 그룹을 해당 그룹의 단일 객체와 동일하게 처리할 수 있는 구조적 디자인 패턴(파티셔닝 디자인 패턴이라고도 함)입니다.

*그림 10-5. 복합 디자인 패턴의 UML 다이어그램*

*그림 10-6. 복합 패턴 예: 덧셈*

### 모노이드 정의

위키피디아의 정의:

> 추상 대수학에서 모노이드는 결합적 이항 연산과 항등원이 있는 집합입니다. 모노이드는 항등원이 있는 반군입니다.

모노이드는 세 가지로 구성된 (S, f, e)입니다:

- **S**: 집합 (모노이드의 기본 집합)
- **f**: 이항 연산 (f : S x S → S)
- **e**: 항등원 (e ∈ S)

### 모노이드의 세 가지 공리

**닫힘 (Closure)**
```
∀ a,b ∈ S: a + b ∈ S
```

**결합법칙 (Associativity)**
```
∀ a,b,c ∈ S: ((a + b) + c) = (a + (b + c))
```

**항등원 (Identity element)**
```
∃ e ∈ S: ∀ a ∈ S: e + a = a 이고 a + e = a
```

### 모노이드와 비모노이드 예제

#### 모노이드 예제

**정수 집합의 최대값 (MAX)**
```
MAX(a, MAX(b, c)) = MAX(MAX(a, b), c)
MAX(a, 0) = a
MAX(0, a) = a
항등원: 0
```

**정수 집합의 덧셈 (+)**
```
(1 + 2) + 3 = 6
1 + (2 + 3) = 6
n + 0 = n
0 + n = n
항등원: 0
```

**정수 집합의 곱셈 (*)**
```
항등원: 1
```

**집합의 합집합/교집합**
```
항등원: 빈 집합 {}
```

**리스트 연결**
```
L + [] = L
[] + L = L
항등원: 빈 리스트 []
```

#### 비모노이드 예제

**정수 집합의 뺄셈 (-)**
```
(1 - 2) - 3 = -4
1 - (2 - 3) = 2
결합법칙을 따르지 않음!
```

**정수 집합의 평균 (MEAN)**
```
MEAN(1, 2, 3, 4, 5) = 3
MEAN(MEAN(1,2,3), MEAN(4,5)) = MEAN(2, 4.5) = 3.25
평균의 평균 ≠ 전체 평균!
```

**정수 집합의 중앙값 (MEDIAN)**
```
MEDIAN(1, 2, 3, 5, 6, 7, 8, 9) = 5.5
MEDIAN(MEDIAN(1,2,3), MEDIAN(5,6,7,8,9)) = MEDIAN(2, 7) = 4.5
중앙값의 중앙값 ≠ 전체 중앙값!
```

> **참고**: 이항 나눗셈 연산 (/)은 실수 집합에 대한 모노이드가 아닙니다:
> ```
> ((12 / 4) / 2) = 1.5
> (12 / (4 / 2)) = 6.0
> ```

### 잘못된 평균 계산 (reduceByKey 사용)

```python
# 잘못된 방법 - 파티셔닝으로 인해 잘못된 값이 나올 수 있음
# rdd: RDD[(key, integer)]
average_per_key = rdd.reduceByKey(lambda x, y: (x+y)/2)
```

### 올바른 평균 계산 (모노이드 사용)

```python
# rdd: RDD[(key, integer)]
# 값을 (sum, count) 쌍으로 만듦: 이것이 모노이드가 됨
rdd2 = rdd.mapValues(lambda n: (n, 1))

# 키별 (sum, count) 찾기
sum_count = rdd2.reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1]))

# (sum, count)가 주어지면 키별 평균 찾기
average_per_key = sum_count.mapValues(lambda x: x[0]/x[1])
```

### 모노이드 MapReduce 예제

**문제**: (key, value) 쌍이 주어지면 키별 값의 평균을 찾기

**매퍼 (모노이드 출력 생성):**
```python
# key: 문자열 객체
# value: key와 연관된 long 데이터 유형
# (key, (sum, count)) 내보냄
def map(key, value):
    emit(key, (value, 1))
```

**컴바이너:**
```python
def combine(key, values):
    sum = 0
    count = 0
    for pair in values:
        sum += pair[0]   # pair.1 = sum
        count += pair[1] # pair.2 = count
    emit(key, (sum, count))
```

**리듀서:**
```python
def reduce(key, values):
    sum = 0
    count = 0
    for pair in values:
        sum += pair[0]
        count += pair[1]
    average = sum / count
    emit(key, average)
```

### PySpark 모노이드 평균 구현

```python
def create_pair(record):
    tokens = record.split(",")
    key = tokens[0]
    number = int(tokens[1])
    return (key, (number, 1))

def add_pairs(a, b):
    sum = a[0] + b[0]
    count = a[1] + b[1]
    return (sum, count)

# 완전한 솔루션
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
input_path = sys.argv[1]

# RDD[String] 생성 (형식: "key,number")
records = spark.sparkContext.textFile(input_path)

# RDD[key, (number, 1)] 생성
key_number_one = records.map(create_pair)

# (sum, count) 집계
sum_count = key_number_one.reduceByKey(add_pairs)

# 키별 평균 찾기
averages = sum_count.mapValues(lambda sc: sc[0] / sc[1])
print("averages.take(5): ", averages.take(5))
```

### 펑터와 모노이드

**펑터**는 함수이면서 객체인 것입니다(동시에 함수와 객체). 모노이드에 고차 함수(펑터 같은)를 적용할 수 있습니다.

```
MONOID = {
   type T
   val e : T
   val plus : T x T -> T
}

functor Prod (M : MONOID) (N : MONOID) = {
   type t = M.T * N.T
   val e = (M.e, N.e)
   fun plus((x1,y1), (x2,y2)) = (M.plus(x1,x2), N.plus(y1,y2))
}
```

### 모노이드 사용 결론

- 매퍼가 모노이드를 생성하면 최적화 및 효율성 목적으로 **컴바이너를 활용**할 수 있습니다
- 컴바이너를 사용하면 **네트워크 트래픽이 줄어들고** MapReduce의 정렬 및 셔플 단계가 빨라집니다
- 함수가 **교환법칙과 결합법칙**(모노이드의 속성)을 따를 때 컴바이너를 사용할 수 있습니다

---

## Binning (비닝)

**비닝**은 여러 개의 연속적인 값을 더 적은 수의 "빈" 또는 버킷으로 그룹화하는 방법입니다.

**예제**: 인구조사 데이터에서 개별 나이를 더 적은 수의 연령 구간(예: 0-5, 6-10, 11-15, …, 96-100+)으로 매핑

**장점**: 특정 값을 검색하기 위해 필요한 데이터 범위를 좁힙니다. 전체 데이터셋이 아닌 데이터의 일부만 검사하여 더 빠른 쿼리를 수행할 수 있습니다.

*그림 10-7. 염색체별 비닝*

### 유전체학 데이터 예제

염색체는 `{chr1, chr2, ..., chr22, chrX, chrY, chrMT}`로 레이블이 지정됩니다. 인간은 30억 쌍의 염색체를 가지고 있습니다. 변이 키 `10:100221486:100221486:G`를 찾으려면 수십억 개의 레코드를 검색해야 하는데, 이는 매우 비효율적입니다.

비닝을 사용하면 모든 데이터를 검색하는 대신 `chr10` 빈만 검색할 수 있습니다.

### 다층 비닝

*그림 10-8. 염색체별 비닝 (다층)*

여러 계층으로 비닝을 구현할 수 있습니다:
1. 먼저 염색체별로
2. 그런 다음 시작 위치의 모듈로로

**변이 구조:**
```
<chromosome><:><start_position><:><stop_position><:><allele>
```

**모듈로 비닝:**
```python
modulo = start_position % 101
```

### PySpark 비닝 구현

```python
# 데이터 생성
variants = [('S-100', 'Prostate-1', '5:163697197:163697197:T', 2),
            ('S-200', 'Prostate-1', '5:3420488:3420488:C', 1),
            ('S-100', 'Genome-1000', '3:107988242:107988242:T', 1),
            ('S-200', 'Genome-1000', '3:54969706:54969706:T', 3)]

columns = ['SAMPLE_ID', 'STUDY_ID', 'VARIANT_KEY', 'ZYGOSITY']
df = spark.createDataFrame(variants, columns)

# chr_id 추출 함수
def extract_chr(variant_key):
    tokens = variant_key.split(":")
    return "chr" + tokens[0]

# UDF 생성
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
extract_chr_udf = udf(extract_chr, StringType())

# 염색체별 비닝
binned_by_chr = df.select("SAMPLE_ID", "STUDY_ID", "VARIANT_KEY",
    "ZYGOSITY", extract_chr_udf("VARIANT_KEY").alias("CHR_ID"))

# 모듈로 함수
def create_modulo(variant_key):
    tokens = variant_key.split(":")
    start_position = int(tokens[1])
    return start_position % 101

# 두 번째 레벨 비닝
from pyspark.sql.types import IntegerType
create_modulo_udf = udf(create_modulo, IntegerType())

binned_by_chr_and_position = df.select("SAMPLE_ID", "STUDY_ID", "VARIANT_KEY",
    "ZYGOSITY", extract_chr_udf("VARIANT_KEY").alias("CHR_ID"),
    create_modulo_udf("VARIANT_KEY").alias("modulo"))
```

### 비닝 정보와 함께 저장

```python
# 비닝 없이 저장
binned_by_chr_and_position.write.mode("append")\
                          .parquet("/tmp/genome1/")

# 비닝 정보와 함께 저장
binned_by_chr_and_position.write.mode("append")\
                          .partitionBy("CHR_ID", "modulo")\
                          .parquet("/tmp/genome2/")
```

---

## Sorting (정렬)

**정렬**은 레코드를 체계적으로 배열하는 프로세스입니다:
- **순서화 (Ordering)**: 특정 기준에 따라 순서가 지정된 시퀀스로 레코드 배열
- **분류 (Categorizing)**: 유사한 속성을 가진 항목 그룹화

### PySpark 정렬 함수

```python
pyspark.RDD.repartitionAndSortWithinPartitions()
pyspark.RDD.sortBy()
pyspark.RDD.sortByKey()
pyspark.sql.DataFrame.sort()
pyspark.sql.DataFrame.sortWithinPartitions()
pyspark.sql.DataFrameWriter.sortBy()
```

---

## 요약 (Summary)

MapReduce 디자인 패턴은 데이터 분석에서 일반적인 패턴입니다. 이러한 디자인 패턴을 통해 유사한 데이터 문제를 효율적으로 해결할 수 있습니다.

### 데이터 디자인 패턴 분류

**요약 패턴 (Summarization patterns)**
- 데이터를 요약하고 그룹화하여 최상위 수준 보기 얻기
- 예: 인-매퍼 결합 (단어 수 문제 해결에 사용), MinMax

**필터링 패턴 (Filtering patterns)**
- 술어를 사용하여 데이터 하위 집합 보기
- 예: Top-10 패턴

**데이터 구성 패턴 (Data organization patterns)**
- 다른 시스템과 작업하거나 MapReduce 분석을 더 쉽게 하기 위해 데이터 재구성
- 예: 비닝 및 정렬 알고리즘

**조인 패턴 (Join patterns)**
- 다양한 데이터셋을 함께 분석하여 흥미로운 관계 발견

**메타 패턴 (Meta patterns)**
- 여러 패턴을 조합하여 다단계 문제 해결 또는 동일한 작업에서 여러 분석 수행

**입력 및 출력 패턴 (Input and output patterns)**
- 영구 저장소(예: HDFS 또는 S3)를 사용하여 데이터를 로드하거나 저장하는 방식 사용자 정의

다음 장에서는 두 개의 대용량 데이터셋 간의 중요한 변환인 **조인**을 수행하기 위한 디자인 패턴을 살펴봅니다.
