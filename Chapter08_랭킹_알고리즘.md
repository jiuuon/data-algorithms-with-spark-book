# Chapter 8: 랭킹 알고리즘 (Ranking Algorithms)

이 장에서는 다음 두 가지 랭킹 알고리즘과 PySpark에서의 구현을 소개합니다:

## 소개되는 알고리즘

### Rank Product (순위 곱)
이 알고리즘은 모든 항목 중에서 항목(예: 유전자)의 순위를 찾습니다. 원래 복제된 마이크로어레이 실험에서 차별적으로 발현된 유전자를 감지하기 위해 개발되었지만, 이후 널리 수용되어 현재는 머신러닝을 포함하여 더 광범위하게 사용됩니다. **Spark는 Rank Product에 대한 API를 제공하지 않으므로** 커스텀 솔루션을 제시합니다.

### PageRank
PageRank는 주어진 그래프에서 노드의 중요도를 측정하는 **반복 알고리즘**입니다. 이 알고리즘은 검색 엔진(예: Google)에서 모든 웹 페이지(문서 집합)에 상대적인 각 웹 페이지(문서)의 중요도를 찾는 데 많이 사용됩니다. 간단히 말해, 웹 페이지 집합이 주어지면 PageRank 알고리즘은 각 페이지에 대한 품질 순위를 계산합니다. Spark API는 PageRank 알고리즘에 대한 여러 솔루션을 제공합니다. GraphFrames API를 사용하는 솔루션과 두 가지 커스텀 솔루션을 제시합니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## Rank Product (순위 곱)

Rank Product는 **생물정보학**(계산 생물학이라고도 함) 분야에서 일반적으로 사용되는 알고리즘입니다. 원래 복제된 마이크로어레이 실험에서 차별적으로 발현된 유전자를 감지하기 위한 생물학적으로 동기가 부여된 테스트로 개발되었습니다. 발현 프로파일링 외에도 통계적 메타 분석 및 일반적인 특징 선택과 같은 다른 응용 도메인에서 순위가 매겨진 목록을 결합하는 데 사용할 수 있습니다.

이 알고리즘은 어떤 통계(예: 평균이나 분산)도 사용하지 않고, 여러 비교에서 항목(예: 유전자)의 순위를 기반으로 점수를 매깁니다. 복제본이 매우 적거나(유전자 분석 맥락에서) 두 연구의 결과가 얼마나 잘 일치하는지 분석하려는 경우에 특히 유용합니다.

### 수학적 정의

Rank Product 알고리즘은 **귀무 가설** 하에서 모든 항목의 순서가 무작위라고 가정할 때, 목록에서 n개 항목 중 상위 r개 중에서 특정 항목을 찾을 확률(p)이 다음과 같다는 가정에 기반합니다:

```
p = r/n
```

이러한 확률을 곱하면 Rank Product의 정의가 됩니다:

```
RP = ∏(ri/ni)
```

여기서 ri는 i번째 목록에서 항목의 순위이고 ni는 i번째 목록의 총 항목 수입니다. **RP 값이 작을수록** 목록 상단에 항목이 배치될 확률이 우연에 의한 것일 확률이 낮습니다.

> **빅데이터 문제인가?** 100개의 연구, 각 연구에 1,000,000개의 분석, 각 분석에 60,000개의 레코드가 있다고 가정합니다. 이는 100 × 1,000,000 × 60,000 = **6,000,000,000,000 레코드**로 번역되며, 이는 확실히 빅데이터입니다.

### Rank Product 계산

n개의 유전자와 k개의 복제본이 주어졌을 때, eg,i를 폴드 변화라 하고 rg,i를 i번째 복제본에서 유전자 g의 순위라 합니다.

기하 평균을 통해 Rank Product(RP)를 계산합니다:

```
RPg = (∏(rg,i))^(1/k)   (i=1 to k)
```

또는:

```
RPg = k√(∏(rg,i))   (i=1 to k)
```

### Rank Product 형식화

구체적인 예를 통해 Rank Product 알고리즘을 이해해 봅시다.

{A1, …, Ak}를 (key, value) 쌍의 데이터셋이라 하고, 키는 데이터셋당 고유합니다. 예를 들어, 키는 항목, 사용자 또는 유전자일 수 있고, 값은 판매된 항목 수, 해당 사용자의 친구 수 또는 폴드 변화나 테스트 발현과 같은 유전자 값일 수 있습니다.

**예제**: 세 개의 데이터셋 A1, A2, A3

**데이터셋 A1:**
```
A1 = { (K1, 30), (K2, 60), (K3, 10), (K4, 80) }
```

내림차순 정렬된 값 기준으로 순위를 할당하면:
```
Rank(A1) = { (K1, 3), (K2, 2), (K3, 4), (K4, 1) }
```
(80 > 60 > 30 > 10이므로, 1이 가장 높은 순위)

**데이터셋 A2:**
```
A2 = { (K1, 90), (K2, 70), (K3, 40), (K4, 50) }
Rank(A2) = { (K1, 1), (K2, 2), (K3, 4), (K4, 3) }
```
(90 > 70 > 50 > 40)

**데이터셋 A3:**
```
A3 = { (K1, 4), (K2, 8) }
Rank(A3) = { (K1, 2), (K2, 1) }
```
(8 > 4)

**Rank Product 계산:**
```
K1: ³√(3 × 1 × 2) = ³√6 ≈ 1.817
K2: ³√(2 × 2 × 1) = ³√4 ≈ 1.587
K3: ²√(4 × 4) = √16 = 4.0
K4: ²√(1 × 3) = √3 ≈ 1.732
```

### Rank Product 예제: 유전자 분석

- S = {S1, S2, …, Sk}를 k개의 연구 집합이라 하자 (각 연구는 마이크로어레이 실험을 나타냄)
- 각 연구 Si는 임의의 수의 분석을 가짐: {Ai1, Ai2, …}
- 각 분석(텍스트 파일로 표현 가능)은 다음 형식의 레코드 집합:
  ```
  <gene_id><,><gene_value_as_double>
  ```

**표 8-1. 연구 1의 유전자 값**

| Assay 1 | Assay 2 | Assay 3 |
|---------|---------|---------|
| g1,1.0 | g1,2.0 | g1,12.0 |
| g2,3.0 | g2,5.0 | null |
| g3,4.0 | null | g3,2.0 |
| g4,1.0 | g4,3.0 | g4,15.0 |

**1단계: 각 유전자의 평균 값 계산 (연구별)**
```
g1, 5.0
g2, 4.0
g3, 2.0
g4, 8.0
```

**2단계: 값으로 정렬**
```
g4, 8.0
g1, 5.0
g2, 4.0
g3, 2.0
```

**3단계: 순위 할당**
```
g4, 8.0, 1
g1, 5.0, 2
g2, 4.0, 3
g3, 2.0, 4
```

### PySpark 솔루션

Spark는 Rank Product 알고리즘에 대한 API를 제공하지 않으므로 커스텀 솔루션을 개발했습니다.

**고수준 단계:**

1. 연구별 유전자별 평균값 찾기 (COPA 점수 사용)
2. 연구별로 유전자를 값으로 정렬하고 순위 값 할당 (1 = 최고값, N = 최저값)
3. 모든 연구에 대해 유전자별 Rank Product 계산

**입력 데이터 형식:**
```
<gene_id><,><gene_value_as_double>
```

**샘플 입력:**
```bash
$ cat /tmp/rankproduct/input/rp1.txt
K_1,30.0
K_2,60.0
K_3,10.0
K_4,80.0

$ cat /tmp/rankproduct/input/rp2.txt
K_1,90.0
K_2,70.0
K_3,40.0
K_4,50.0

$ cat /tmp/rankproduct/input/rp3.txt
K_1,4.0
K_2,8.0
```

**출력 데이터 형식:**
```
<gene_id><,><R><,><N>
```
여기서 R은 모든 입력 데이터셋 간의 Rank Product이고 N은 Rank Product 계산에 참여하는 값의 수입니다.

#### combineByKey()를 사용한 Rank Product 솔루션

**드라이버 프로그램:**

```python
# SparkSession 인스턴스 생성
spark = SparkSession.builder.getOrCreate()

# 입력 매개변수 처리
output_path = sys.argv[1]

# K = 처리할 연구 수
K = int(sys.argv[2])

# 연구 입력 경로 정의
studies_input_path = [sys.argv[i+3] for i in range(K)]

# 단계 1: 연구별 유전자별 평균 계산
means = [compute_mean(studies_input_path[i]) for i in range(K)]

# 단계 2: 연구별 각 유전자의 순위 계산
ranks = [assign_rank(means[i]) for i in range(K)]

# 단계 3: 각 유전자의 Rank Product 계산
rank_products = compute_rank_products(ranks)

# 단계 4: 결과 저장
rank_products.saveAsTextFile(output_path)
```

**단계 1: 연구별 유전자별 평균 계산**

```python
def compute_mean(input_path):
    # 문자열 레코드로서의 유전자: RDD[String]
    raw_genes = spark.sparkContext.textFile(input_path)
    
    # RDD[(String, Double)] = RDD[(gene_id, test_expression)] 생성
    genes = raw_genes.map(create_pair)
    
    # RDD[(gene_id, (sum, count))] 생성
    genes_combined = genes.combineByKey(
        lambda v: (v, 1),                       # createCombiner
        lambda C, v: (C[0]+v, C[1]+1),         # addAndCount
        lambda C, D: (C[0]+D[0], C[1]+D[1])    # mergeCombiners
    )
    
    # 유전자별 평균 계산
    genes_mean = genes_combined.mapValues(lambda p: float(p[0])/float(p[1]))
    return genes_mean
```

**단계 2: 연구별 각 유전자의 순위 계산**

```python
def assign_rank(rdd):
    # 키와 값 교환 (키로 정렬에 사용)
    # 값을 abs(value)로 변환
    swapped_rdd = rdd.map(lambda v: (abs(v[1]), v[0]))
    
    # COPA 점수를 내림차순으로 정렬
    # zipWithIndex()로 인덱스를 추가하려면 1개 파티션 필요
    sorted_rdd = swapped_rdd.sortByKey(False, 1)
    
    # zipWithIndex() 사용. Zip 값은 0, 1, 2, ...
    # 순위에는 1, 2, 3, ...이 필요하므로
    # Rank Product 계산 시 1을 더함
    indexed = sorted_rdd.zipWithIndex()
    
    # 인덱스에 1을 더해 0이 아닌 1부터 시작
    ranked = indexed.map(lambda v: (v[0][1], v[1]+1))
    return ranked
```

**단계 3: 각 유전자의 Rank Product 계산**

```python
def compute_rank_products(ranks):
    # 모든 순위를 하나로 결합
    union_rdd = spark.sparkContext.union(ranks)
    
    # combineByKey()를 사용하여 유전자별로 결합
    combined_by_gene = union_rdd.combineByKey(
        lambda v: (v, 1),                       # createCombiner
        lambda C, v: (C[0]*v, C[1]+1),         # multiplyAndCount
        lambda C, D: (C[0]*D[0], C[1]+D[1])    # mergeCombiners
    )
    
    # Rank Product와 요소 수 계산
    rank_products = combined_by_gene.mapValues(
        lambda v: (pow(float(v[0]), 1.0/float(v[1])), v[1])
    )
    
    return rank_products
```

**최종 출력:**
```bash
$ cat /rankproduct/output/part*
(K_2,(1.5874010519681994, 3))
(K_1,(1.8171205928321397, 3))
(K_4,(1.7320508075688772, 2))
(K_3,(4.0, 2))
```

> **참고**: `combineByKey()` 솔루션이 `groupByKey()` 솔루션보다 더 확장 가능합니다. `combineByKey()`는 가능한 한 많이 combiner를 사용하지만, `groupByKey()`는 모든 값을 단일 위치로 가져온 다음 필요한 알고리즘을 적용합니다.

---

## PageRank

이 섹션에서는 또 다른 랭킹 알고리즘인 **PageRank**에 주목합니다. 이 알고리즘은 Google을 다른 검색 엔진과 차별화시켰으며, 검색 엔진이 사용자가 보고 싶어할 페이지를 아는 데 여전히 필수적인 부분입니다. 다른 페이지에 비해 페이지의 관련성이나 중요도를 결정할 수 있게 해주기 때문입니다. PageRank 알고리즘의 확장은 스팸 대응에도 사용되었습니다.

### PageRank 개념

PageRank 알고리즘은 그래프(예: 인터넷의 웹 페이지)에서 각 노드의 중요도를 측정합니다. 노드 u에서 노드 v로의 에지가 v의 중요도에 대한 u의 지지를 나타낸다고 가정합니다. **주요 전제는 다른 중요한 노드가 해당 노드를 가리키면 해당 노드가 중요하다는 것입니다.**

예를 들어, Twitter 사용자가 많은 다른 사용자(특히 자신이 많은 팔로워를 가진 사용자)에 의해 팔로우되면 해당 사용자는 높은 순위를 가집니다.

*그림 8-1. PageRank 예제*

```
     ┌───┐
     │ B │←─────────────────┐
     └─┬─┘                  │
       │                    │
       ▼                    │
     ┌───┐     ┌───┐     ┌───┐
     │ C │←────│ A │────→│ D │
     └───┘     └───┘     └───┘
```

페이지 C가 페이지 E보다 높은 PageRank를 가집니다. C로의 링크가 적지만, C로의 유일한 링크가 매우 중요한 페이지(페이지 B)에서 오기 때문입니다. 따라서 가치가 높습니다.

### PageRank 알고리즘 정의

페이지 A가 페이지 {T1, …, Tn}에 의해 가리켜진다(인용된다)고 가정합니다. 페이지 A의 PageRank(PR)는 다음과 같이 주어집니다:

```
PR(A) = (1-d) + d × (PR(T1)/L(T1) + ... + PR(Tn)/L(Tn))
```

여기서:
- **d**: 감쇠 인자 (0과 1 사이, 일반적으로 0.85)
- **PR(Ti)**: 페이지 A에 링크하는 페이지 Ti의 PageRank
- **L(Ti)**: 페이지 Ti의 아웃바운드 링크 수

> **감쇠 인자의 이유**: PageRank는 랜덤 서퍼 모델에 기반합니다. 감쇠 인자는 사용자가 링크 클릭을 중단하고 다른 랜덤 페이지를 요청할 확률을 나타냅니다(예: 현재 페이지의 링크를 따르지 않고 새 URL을 직접 입력). 0.85의 감쇠 인자는 일반 사용자가 페이지의 어떤 링크도 따르지 않고 대신 새 랜덤 URL로 이동할 확률이 약 15%라고 가정합니다.

**참고**: PageRank는 웹 페이지에 대한 확률 분포를 형성하므로 모든 웹 페이지의 PageRank 합은 1이 됩니다.

### PageRank의 반복 계산

N개의 웹 페이지가 주어지면 PageRank는 반복적으로 또는 대수적으로 계산할 수 있습니다.

**반복 방법:**

1. **(t = 0)에서**, 초기 확률 분포 가정:
   ```
   PR(pi, 0) = 1/N
   ```

2. **각 시간 단계에서**, 다음과 같이 계산:
   ```
   PR(pi, t+1) = (1-d)/N + d × Σ(PR(pj, t)/L(pj))
   ```

### PageRank 계산 예제

다음과 같은 간단한 그래프가 있다고 가정합니다:

```bash
$ cat simple_graph.txt
A B
B A
A D
D A
```

d = 0.85로 설정하면:
```
PR(A) = (1-d) + d × (PR(B)/L(B) + PR(D)/L(D))
PR(B) = (1-d) + d × (PR(A)/L(A))
PR(D) = (1-d) + d × (PR(A)/L(A))
```

여기서:
```
L(A) = 2
L(B) = 1
L(D) = 1
```

**표 8-2. 초기값 1.00으로 PageRank 반복**

| 반복 | PR(A) | PR(B) | PR(D) |
|------|-------|-------|-------|
| 0 | 1.0000 | 1.0000 | 1.0000 |
| 1 | 1.8500 | 0.9362 | 0.9362 |
| ... | ... | ... | ... |
| 99 | 1.4595 | 0.7703 | 0.7703 |
| 100 | 1.4595 | 0.7703 | 0.7703 |

**표 8-3. 초기값 40.00으로 PageRank 반복**

| 반복 | PR(A) | PR(B) | PR(D) |
|------|-------|-------|-------|
| 0 | 40.0000 | 40.0000 | 40.0000 |
| 1 | 68.1500 | 29.1138 | 29.1137 |
| ... | ... | ... | ... |
| 99 | 1.4595 | 0.7703 | 0.7703 |
| 100 | 1.4595 | 0.7703 | 0.7703 |

두 경우 모두 100번 반복 후 결과는 동일합니다:
```
PR(A) = 1.4595
PR(B) = 0.7703
PR(D) = 0.7703
```

---

### RDD를 사용한 커스텀 PageRank (PySpark)

**입력 데이터 형식:**
```
<source-URL-ID><,><neighbor-URL-ID>
```

**출력 데이터 형식:**
```
<URL-ID> <page-rank-value>
```

**샘플 출력 (15번 반복):**
```bash
$ spark-submit pagerank.py pagerank_data.txt 15
1 has rank: 0.86013842528.
3 has rank: 0.33174213968.
2 has rank: 0.33174213968.
5 has rank: 0.473769824736.
4 has rank: 0.33174213968.
```

**PySpark 솔루션 단계:**

**1. 입력 경로와 반복 횟수 읽기:**
```python
input_path = sys.argv[1]
num_of_iterations = int(sys.argv[2])
```

**2. SparkSession 인스턴스 생성:**
```python
spark = SparkSession.builder.getOrCreate()
```

**3. 입력 경로에서 RDD[String] 생성:**
```python
records = spark.sparkContext.textFile(input_path)
```

**4. 입력 파일에서 모든 URL을 로드하고 이웃 초기화:**
```python
def create_pair(record_of_urls):
    tokens = record_of_urls.split(",")
    source_URL = tokens[0]
    neighbor_URL = tokens[1]
    return (source_URL, neighbor_URL)

links = records.map(lambda rec: create_pair(rec)) \
               .distinct() \
               .groupByKey() \
               .cache()
```

**5. URL 이웃을 1.0의 순위로 변환:**
```python
ranks = links.map(lambda url_neighbors: (url_neighbors[0], 1.0))
```

**6. URL 순위를 반복적으로 계산하고 업데이트:**
```python
def recalculate_rank(rank):
    new_rank = (rank * 0.85) + 0.15
    return new_rank

def compute_contributions(urls_rank):
    urls = urls_rank[1][0]
    rank = urls_rank[1][1]
    num_urls = len(urls)
    for url in urls:
        yield (url, rank / num_urls)

for iteration in range(num_of_iterations):
    contributions = links.join(ranks) \
                         .flatMap(compute_contributions)
    ranks = contributions.reduceByKey(lambda x,y: x+y) \
                        .mapValues(recalculate_rank)
```

**7. 모든 URL의 PageRank 값을 수집하고 출력:**
```python
for (link, rank) in ranks.collect():
    print("%s has rank: %s." % (link, rank))
```

---

### 인접 행렬을 사용한 커스텀 PageRank

**인접 행렬**은 유한 그래프를 나타내는 데 사용되는 행렬입니다. 행렬의 요소는 노드 쌍이 그래프에서 인접한지 여부를 나타냅니다.

*그림 8-2. 5개 노드가 있는 간단한 방향 그래프*

```
A → B, C, D
B → C, E
C → A, D, E
D → E
E → B
```

**인접 행렬:**
```
A B C D
B C E
C A D E
D E
E B
```

그래프나 행렬을 시각적으로 검사하면 E가 중요한 노드임을 알 수 있습니다(다른 많은 노드에 의해 참조되므로). 따라서 노드 E의 PageRank 값이 다른 노드보다 높을 것으로 예상합니다.

**PySpark 솔루션 (3단계):**

1. **매핑**: 각 노드 i에 대해 각 아웃링크에 할당할 값(rank / 이웃 수)을 계산하고 인접 노드에 전파
2. **리듀싱**: 각 노드 i에 대해 들어오는 투표/값을 합산하고 순위(Ri) 업데이트
3. **반복**: 값이 수렴할 때까지(안정적이거나 정의된 마진 내) 반복

```python
# SparkSession 인스턴스 생성
spark = SparkSession.builder.getOrCreate()

# 인접 목록 읽기 및 RDD[String] 생성
matrix = spark.sparkContext.textFile(input_path)
# matrix= ['A B C D', 'B C E', 'C A D E', 'D E', 'E B']

def create_pair(x):
    tokens = x.split(" ")
    return (tokens[0], tokens[1:])

links = matrix.map(create_pair)
# links= [('A', ['B', 'C', 'D']),
#         ('B', ['C', 'E']),
#         ('C', ['A', 'D', 'E']),
#         ('D', ['E']),
#         ('E', ['B'])]

# 노드 수 찾기
N = links.count()

# 순위 생성 및 초기화
ranks = links.map(lambda node: (node[0], 1.0/N))
# ranks= [('A', 0.2), ('B', 0.2), ('C', 0.2), ('D', 0.2), ('E', 0.2)]

# PageRank 알고리즘의 3단계 구현
for i in range(ITERATIONS):
    ranks = links.join(ranks) \
        .flatMap(lambda x: [(i, float(x[1][1])/len(x[1][0])) for i in x[1][0]]) \
        .reduceByKey(lambda x,y: x+y)
```

**부분 출력:**
```
[('A', 0.0667), ('B', 0.2667), ('C', 0.1667), ('D', 0.1334), ('E', 0.3667)]
[('A', 0.0556), ('B', 0.3889), ('C', 0.1556), ('D', 0.0778), ('E', 0.3223)]
...
[('A', 0.0638), ('B', 0.3404), ('C', 0.1915), ('D', 0.0851), ('E', 0.3191)]
[('A', 0.0638), ('B', 0.3404), ('C', 0.1915), ('D', 0.0851), ('E', 0.3191)]
```

PageRank 알고리즘은 **노드 E가 가장 중요한 노드**임을 나타냅니다(PageRank 0.3191이 가장 높음).

**확인 (확률 분포):**
```
PR(A) + PR(B) + PR(C) + PR(D) + PR(E) = 
0.0638 + 0.3404 + 0.1915 + 0.0851 + 0.3191 = 0.9999 ≈ 1
```

---

### GraphFrames를 사용한 PageRank

Chapter 6에서 소개한 GraphFrames 패키지를 사용하여 그래프의 PageRank를 찾는 방법입니다. 주어진 그래프의 PageRank를 계산하는 최소 두 가지 방법이 있습니다:

#### 방법 1: 허용 오차 (Tolerance)

수렴 시 허용되는 허용 오차를 지정합니다 (더 작은 허용 오차 = 더 정확한 결과):

```python
# GraphFrame 인스턴스로 그래프 구축
graph = GraphFrame(vertices, edges)

# 참고: maxIter()와 tol()을 동시에 지정할 수 없음
# 감쇠 인자 = 1 - 0.15 = 0.85
# tol = 수렴 시 허용되는 허용 오차 (작을수록 더 정확)
pagerank = graph \
    .pageRank() \
    .resetProbability(0.15) \
    .tol(0.0001) \
    .run()
```

#### 방법 2: 최대 반복 횟수 (Maximum Iterations)

알고리즘이 실행될 수 있는 최대 반복 횟수를 지정합니다 (더 많은 반복 = 더 정확한 결과):

```python
# GraphFrame 인스턴스로 그래프 구축
graph = GraphFrame(vertices, edges)

# 참고: maxIter()와 tol()을 동시에 지정할 수 없음
# 감쇠 인자 = 1 - 0.15 = 0.85
# maxIter = 최대 반복 횟수 (높을수록 더 정확)
pagerank = graph \
    .pageRank() \
    .resetProbability(0.15) \
    .maxIter(30) \
    .run()
```

---

## 요약 (Summary)

요약하면:

- **두 가지 랭킹 알고리즘**을 다루었습니다:
  - **Rank Product**: 주로 유전자 분석에서 사용
  - **PageRank**: 주로 검색 엔진 알고리즘에서 사용

- **Spark는 Rank Product에 대한 API를 제공하지 않으므로** 커스텀 PySpark 솔루션을 제시했습니다.

- **Spark는 레코드 수준 알고리즘과 그래프 알고리즘 모두를 처리할 수 있습니다**. PageRank의 두 가지 커스텀 PySpark 구현과 GraphFrames API 사용법을 제시했습니다.

다음 장에서는 몇 가지 실용적인 기본 데이터 디자인 패턴에 주목할 것입니다.
