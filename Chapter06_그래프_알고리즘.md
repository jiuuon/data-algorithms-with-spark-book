# Chapter 6: 그래프 알고리즘 (Graph Algorithms)

지금까지 주로 레코드 데이터에 초점을 맞춰왔습니다. 레코드 데이터는 일반적으로 플랫 파일이나 관계형 데이터베이스에 저장되며 행렬(명명된 열이 있는 행 집합)로 표현될 수 있습니다. 이제 두 개 이상의 데이터 포인트 간의 관계를 나타내는 그래프 기반 데이터에 주목해 보겠습니다.

일반적인 예는 소셜 네트워크 데이터입니다: 예를 들어 "Alex"가 "Jane"의 "친구"이고 "Jane"이 "Bob"의 "친구"라면 이러한 관계는 그래프를 형성합니다. 항공/비행 데이터는 그래프 데이터의 또 다른 일반적인 예입니다. 이 장에서 이 두 가지(및 기타)를 살펴볼 것입니다.

데이터 구조는 효과적으로 사용할 수 있도록 컴퓨터에서 데이터를 구성하고 저장하는 특정 방법입니다. 이전 장에서 주로 다룬 선형 데이터 구조(배열, 리스트, 튜플 등) 외에도 트리, 해시 맵, 그래프와 같은 비선형 구조가 있습니다.

이 장에서는 방향 및 무방향 그래프를 표현하고, 그래프를 쿼리 및 분석하고, 그래프에서 알고리즘을 실행하기 위한 API를 제공하는 Spark용 강력한 외부 패키지인 **GraphFrames**를 소개합니다. 먼저 그래프가 무엇이고 어디에 사용되는지 살펴본 다음 PySpark에서 GraphFrames API를 사용하여 그래프를 구축하고 쿼리하는 방법을 살펴보겠습니다. 삼각형 찾기 및 모티프 찾기와 같은 GraphFrames가 지원하는 알고리즘 몇 가지를 자세히 살펴본 다음 실제 애플리케이션을 살펴보겠습니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 그래프 소개 (Introduction to Graphs)

그래프는 데이터의 관계를 시각적으로 설명하는 데 사용되는 비선형 데이터 구조입니다. 비공식적으로 그래프는 쌍 (V, E)입니다. 여기서:

- **V**는 정점(vertices)이라고 하는 노드 집합입니다.
- **E**는 에지(edges)라고 하는 정점 쌍의 컬렉션입니다.
- V(정점)와 E(에지)는 위치이며 요소를 저장합니다.

일반적으로 각 노드는 고유 식별자와 관련 속성 집합으로 식별됩니다. 에지는 두 노드 식별자(소스 및 대상 노드)와 관련 속성 집합으로 식별됩니다. **경로(path)**는 두 정점 사이의 에지 시퀀스를 나타냅니다.

예를 들어, 항공 네트워크의 경우:
- 정점은 공항을 나타내고 세 글자 공항 코드와 기타 중요한 정보(도시, 주 등)를 저장합니다.
- 에지는 두 공항 간의 비행 경로를 나타내고 경로의 마일리지를 저장합니다.

*그림 6-1. 방향 및 무방향 에지*

```
방향 에지 (Directed Edge):
    u ────→ v
    (소스)   (목적지)

무방향 에지 (Undirected Edge):
    u ────── v
    (순서 없음)
```

에지는 **방향(directed)** 또는 **무방향(undirected)**일 수 있습니다:
- **방향 에지**는 정점의 순서 쌍 (u, v)로 구성됩니다. 여기서 첫 번째 정점(u)은 소스이고 두 번째 정점(v)은 목적지입니다.
- **무방향 에지**는 정점의 비순서 쌍 (u, v)로 구성됩니다.

마찬가지로 그래프는 **방향(directed)**(방향 에지로 구성) 또는 **무방향(undirected)**(무방향 에지로 구성)일 수 있습니다.

*그림 6-2. 방향 그래프 예제*

```
    SJC ────→ LAX ────→ DFW
     │                   ↑
     ↓                   │
    SFO ────→ ORD ──────┘
```

*그림 6-3. 무방향 그래프 예제*

```
    A ────── B ────── C
    │        │        │
    D ────── E ────── F
```

> **참고**: 방향 그래프를 무방향 그래프로 변환하려면 모든 방향 에지에 대해 추가 에지를 추가합니다. 즉, (u, v) 방향 에지가 있으면 (v, u) 에지를 추가합니다.

특정 유형의 데이터는 그래프를 사용하여 표현하기에 특히 적합합니다. 예를 들어, 네트워크 분석에서 데이터는 일반적으로 그래프 또는 그래프 집합으로 모델링됩니다. 그래프와 행렬은 소셜 액터(사용자, 친구, 팔로워)와 객체(제품, 스토리, 유전자 등) 간의 관계 패턴에 대한 정보를 표현하고 분석하는 데 일반적으로 사용됩니다.

---

## GraphFrames API

Spark는 PageRank, 최단 경로, 연결된 컴포넌트, 삼각형 개수와 같은 그래프 알고리즘을 구현하기 위한 두 가지 별개의 강력한 API를 제공합니다: **GraphX**와 **GraphFrames**.

- **GraphX**는 RDD를 기반으로 하는 Spark의 핵심 컴포넌트입니다.
- **GraphFrames**(오픈 소스 외부 라이브러리)는 DataFrame을 기반으로 합니다.

이 책에서는 GraphFrames에 집중합니다. 작성 시점에 GraphX(빠른 분산 컴퓨팅에 최적화된 범용 그래프 처리 라이브러리)는 Scala와 Java용 API만 있고 Python용은 없기 때문입니다. GraphFrames는 세 가지 언어 모두에서 고수준 API를 제공하므로 PySpark에서 사용할 수 있습니다.

**표 6-1. GraphFrames vs GraphX**

| 기능 | GraphFrames | GraphX |
|------|-------------|--------|
| 기반 | DataFrames | RDDs |
| 지원 언어 | Scala, Java, Python | Scala, Java |
| 사용 사례 | 알고리즘 및 쿼리 | 알고리즘 |
| 정점/에지 속성 | 임의 개수의 DataFrame 열 | 임의의 정점(VD) 또는 에지(ED) 타입 |
| 반환 타입 | GraphFrame 또는 DataFrame | Graph<VD,ED> 또는 RDD |
| 모티프 찾기 지원 | 예 | 직접 지원 없음 |

### GraphFrame 클래스

GraphFrames 라이브러리의 메인 클래스는 `graphframes.GraphFrame`입니다:

```python
class GraphFrame:
    def vertices: DataFrame       # 정점 DataFrame
    def edges: DataFrame          # 에지 DataFrame
    def find(pattern: String): DataFrame  # 모티프 찾기
    def degrees(): DataFrame      # 각 정점의 차수
    def pageRank(): GraphFrame    # PageRank 알고리즘
    def connectedComponents(): GraphFrame  # 연결된 컴포넌트
    ...
```

### GraphFrames 사용 방법

GraphFrames는 외부 패키지이므로 PySpark 셸에서 사용하려면 명시적으로 사용 가능하게 해야 합니다:

```bash
export SPARK_HOME=/Users/mparsian/spark-3.2.0
export GF="graphframes:graphframes:0.8.2-spark3.2-s_2.12"
$SPARK_HOME/bin/pyspark --packages $GF
...
>>> from graphframes import GraphFrame
```

*그림 6-4. 간단한 그래프*

```
    Alice (a) ──friend──→ Bob (b)
                           │
                         follow
                           ↓
                      Charlie (c)
                           │
                         follow
                           ↓
                         Bob (b)
```

### 그래프 구축 단계

**1단계: 정점 DataFrame 생성**

`id` 열은 GraphFrames API에서 필수입니다. 구축할 그래프의 모든 정점을 고유하게 식별합니다:

```python
>>> # spark는 SparkSession 인스턴스
>>> vertices = [("a", "Alice", 34),
...             ("b", "Bob", 36),
...             ("c", "Charlie", 30)]
>>> column_names = ["id", "name", "age"]
>>> v = spark.createDataFrame(vertices, column_names)
>>> v.show()
+---+-------+---+
| id|   name|age|
+---+-------+---+
|  a|  Alice| 34|
|  b|    Bob| 36|
|  c|Charlie| 30|
+---+-------+---+
```

**2단계: 에지 DataFrame 생성**

`src`와 `dst` 열은 소스 및 목적지 정점 ID를 나타내며 필수입니다:

```python
>>> edges = [("a", "b", "friend"),
...          ("b", "c", "follow"),
...          ("c", "b", "follow")]
>>> column_names = ["src", "dst", "relationship"]
>>> e = spark.createDataFrame(edges, column_names)
>>> e.show()
+---+---+------------+
|src|dst|relationship|
+---+---+------------+
|  a|  b|      friend|
|  b|  c|      follow|
|  c|  b|      follow|
+---+---+------------+
```

**3단계: 그래프 생성**

```python
>>> from graphframes import GraphFrame
>>> graph = GraphFrame(v, e)
>>> graph
GraphFrame(v:[id: string, name: string ... 1 more field],
           e:[src: string, dst: string ... 1 more field])
```

**4단계: 쿼리 및 알고리즘 적용**

In-degree 쿼리 (각 정점으로 들어오는 에지 수):

```python
>>> graph.inDegrees.show()
+---+--------+
| id|inDegree|
+---+--------+
|  c|       1|
|  b|       2|
+---+--------+
```

"follow" 연결 수 세기:

```python
>>> graph.edges.filter("relationship = 'follow'").count()
2
```

PageRank 알고리즘 실행:

```python
>>> pageranks = graph.pageRank(resetProbability=0.01, maxIter=20)
>>> pageranks.vertices.select("id", "pagerank").show()
+---+------------------+
| id|          pagerank|
+---+------------------+
|  b|1.0905890109440908|
|  a|              0.01|
|  c|1.8994109890559092|
+---+------------------+
```

### GraphFrames 알고리즘

GraphFrames API는 다음 알고리즘을 지원합니다:

- **모티프 찾기 (Motif finding)**
- **너비 우선 탐색 (BFS)**
- **연결된 컴포넌트 (Connected components)**
- **강하게 연결된 컴포넌트 (Strongly connected components)**
- **레이블 전파 (Label propagation)**
- **PageRank**
- **최단 경로 (Shortest path)**
- **삼각형 개수 (Triangle count)**

---

## 삼각형 찾기 (Finding Triangles)

삼각형 개수 세기(그래프의 각 노드에 대한 삼각형 수 세기)는 소셜 네트워크 분석에서 커뮤니티의 응집력을 감지하고 측정하는 데 사용되는 일반적인 작업입니다. 클러스터링 계수와 같은 네트워크 지표 계산에도 자주 사용됩니다.

### 정의

T = (a, b, c)를 그래프 G에서 세 개의 서로 다른 노드 집합이라고 하자:
- **Triad(삼합)**: 두 노드가 연결된 경우 {(a, b), (a, c)}
- **Triangle(삼각형)**: 세 노드가 모두 연결된 경우 {(a, b), (a, c), (b, c)}

### 단계 1: 그래프 구축

```python
>>> # SparkSession available as 'spark'.
>>> vertices = [('a', 'Alice', 34),
...             ('b', 'Bob', 36),
...             ('c', 'Charlie', 30),
...             ('d', 'David', 29),
...             ('e', 'Esther', 32),
...             ('f', 'Fanny', 36),
...             ('g', 'Gabby', 60)]

>>> edges = [('a', 'b', 'friend'),
...          ('b', 'c', 'follow'),
...          ('c', 'b', 'follow'),
...          ('f', 'c', 'follow'),
...          ('e', 'f', 'follow'),
...          ('e', 'd', 'friend'),
...          ('d', 'a', 'friend'),
...          ('a', 'e', 'friend')]

>>> v = spark.createDataFrame(vertices, ["id", "name", "age"])
>>> e = spark.createDataFrame(edges, ["src", "dst", "relationship"])
>>> from graphframes import GraphFrame
>>> graph = GraphFrame(v, e)
```

### 단계 2: 삼각형 개수 세기

```python
>>> results = graph.triangleCount()
>>> results.show()
+-----+---+-------+---+
|count| id|   name|age|
+-----+---+-------+---+
|    0|  g|  Gabby| 60|
|    0|  f|  Fanny| 36|
|    1|  e| Esther| 32|
|    1|  d|  David| 29|
|    0|  c|Charlie| 30|
|    0|  b|    Bob| 36|
|    1|  a|  Alice| 34|
+-----+---+-------+---+

>>> results.select("id", "count").show()
+---+-----+
| id|count|
+---+-----+
|  g|    0|
|  f|    0|
|  e|    1|
|  d|    1|
|  c|    0|
|  b|    0|
|  a|    1|
+---+-----+
```

결과는 그래프에 세 개의 삼각형이 있음을 시사합니다. 그러나 이것들은 모두 다른 루트를 가진 동일한 삼각형입니다:

```
e를 루트로 하는 삼각형: e -> d -> a -> e
d를 루트로 하는 삼각형: d -> a -> e -> d
a를 루트로 하는 삼각형: a -> e -> d -> a
```

---

## 모티프 찾기 (Motif Finding)

그래프에서 모티프는 삼각형 및 기타 하위 그래프와 같은 정점 간의 상호 작용 패턴입니다. 예를 들어, Twitter 데이터는 양방향이 아니므로(Alex가 Bob을 팔로우하면 Bob이 Alex를 팔로우한다는 보장이 없음) 모티프 찾기를 사용하여 모든 양방향 사용자 관계를 찾을 수 있습니다.

GraphFrames는 구조적 쿼리를 표현하기 위한 간단한 도메인 특화 언어(DSL)를 사용합니다:

```python
graph.find("(a)-[e1]->(b); (b)-[e2]->(a)")
```

이 쿼리는 양방향으로 에지로 연결된 정점 쌍 {a, b}를 검색합니다.

### DSL 정의

- **에지**: 패턴의 기본 단위. `"(a)-[e]->(b)"`는 정점 a에서 정점 b로의 에지 e를 표현합니다.
- **패턴**: 에지의 합집합. 에지 패턴은 세미콜론(;)으로 결합할 수 있습니다.
- **이름 지정**: 정점과 에지에 이름을 지정할 수 있습니다. 예: `"(a)-[e]->(b)"`에는 정점 {a, b}와 에지 e가 있습니다.
- **익명 요소**: 필요하지 않을 때 정점이나 에지의 이름을 생략할 수 있습니다. 예: `"(a)-[]->(b)"`
- **부정**: `!`를 사용하여 에지가 그래프에 존재하지 않아야 함을 나타낼 수 있습니다. 예: `"(a)-[]->(b); !(b)-[]->(a)"`는 a에서 b로의 에지가 있지만 b에서 a로의 에지가 없는 경우를 찾습니다.

### 모티프로 삼각형 개수 세기

**Trial 1**: 삼각형을 "a -> b -> c -> a"로 찾기

```python
>>> triangles = graph.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
>>> triangles.show()
# 중복 출력 문제 있음
```

**Trial 2**: 필터 추가하여 중복 제거

```python
>>> triangles = graph.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)") \
...     .filter("e1.src < e1.dst")
# 여전히 일부 중복 있음
```

**Trial 3**: 추가 필터로 고유 삼각형 식별

```python
>>> triangles = graph.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)") \
...     .filter("e1.src < e1.dst") \
...     .filter("e2.src < e2.dst")
>>> triangles.show()
+-----+------+-----+------+-----+------+
|    a|    e1|    b|    e2|    c|    e3|
+-----+------+-----+------+-----+------+
|[1,1]|[1,2,]|[2,2]|[2,4,]|[4,4]|[4,1,]|
|[2,2]|[2,3,]|[3,3]|[3,4,]|[4,4]|[4,2,]|
|[5,5]|[5,6,]|[6,6]|[6,7,]|[7,7]|[7,5,]|
+-----+------+-----+------+-----+------+
```

### 모티프로 고유 삼각형 찾기

```python
>>> graph = GraphFrame(vertices_df, edges_df)
>>> # 중복이 있을 수 있는 모든 삼각형 찾기
>>> motifs = graph.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)")
>>> print("motifs.count()=", motifs.count())
42

>>> # 중복 삼각형 제거, a > b > c인 {a, b, c} 삼각형만 유지
>>> unique_triangles = motifs[(motifs.a > motifs.b) & (motifs.b > motifs.c)]
>>> unique_triangles.count()
7
```

참고: `motifs.count()`는 42를 반환했고(삼각형은 6가지 다른 방식으로 표현될 수 있으므로) `unique_triangles.count()`는 7을 반환합니다(6 × 7 = 42).

### 기타 모티프 찾기 예제

**양방향 정점 찾기**:

```python
bidirectional = graph.find("(a)-[e1]->(b); (b)-[e2]->(a)")
```

**하위 그래프 찾기**:

```python
paths = graph.find("(a)-[e]->(b)") \
    .filter("e.relationship = 'follow'") \
    .filter("a.age < b.age")
```

**친구 추천**:

```python
# 모티프: "A -> B", "B -> C", but not "A -> C"
results = graph.find("(A)-[]->(B); (B)-[]->(C); !(A)-[]->(C)")
results_filtered = results.filter("A.id != C.id")
recommendations = results_filtered.select("A", "C")
```

---

## 실제 애플리케이션 (Real-World Applications)

### 유전자 분석 (Gene Analysis)

유전자는 부모에서 자손으로 전달되어 자손의 특성을 결정하는 유전 단위입니다. 유전자 관계는 유전자 상호 작용 데이터(정점이 유전자를 나타내고 에지가 유전자 간의 관계를 나타내는 방향 그래프)를 기반으로 레이블이 지정된 전이 그래프로 다운 증후군에 대해 분석되었습니다.

예를 들어, 세 정점(XAB2, ERCC8, POLR2A - 세 개의 유전자를 나타냄)과 두 에지(그들 사이의 상호 작용을 나타냄)는 다음 원시 데이터로 표현될 수 있습니다:

```
XAB2,ERCC8,Reconstituted Complex
XAB2,POLR2A,Affinity Capture-Western
```

중요한 분석 중 하나는 특정 정점 사이의 모티프를 찾는 것으로, 다운 증후군이나 알츠하이머병과 같은 상태를 감지하는 데 도움이 될 수 있습니다.

*그림 6-8. Hedgehog 신호 경로 관계*

```
SHH ──→ PTCH ──→ GLI ──→ WNT1
```

*그림 6-9. 알츠하이머병과 연결된 유전자 조절 네트워크*

이러한 패턴과 관계는 GraphFrames API의 모티프 찾기 기능으로 쉽게 감지할 수 있습니다. PageRank 알고리즘을 사용하여 가장 중요한 유전자를 찾거나 레이블 전파 알고리즘을 여러 번 반복 실행하여 유전자 커뮤니티를 찾을 수도 있습니다.

**유전자를 위한 모티프 찾기**:

HSP를 모티프로 표현하려면:

```python
hsp = graph.find(
    "(shh)-[e1]->(ptch); " +
    "(ptch)-[e2]->(gli); " +
    "(gli)-[e3]->(wnt1)") \
    .filter("shh.id = 'SHH'") \
    .filter("ptch.id = 'PTCH'") \
    .filter("gli.id = 'GLI'") \
    .filter("wnt1.id = 'WNT1'")
```

이것은 매우 강력하고 간단합니다: 서로 연결된 세 노드를 검색하고 특정 노드로 추가 제한합니다.

---

### 소셜 추천 (Social Recommendations)

추천 시스템은 요즘 소셜 네트워크(Twitter, Facebook 등) 및 쇼핑 사이트(Amazon 등)와 같은 애플리케이션에서 인기가 있습니다.

두 가지 유형의 객체가 있다고 가정합니다: 사용자와 테이블(사용자 간에 전송된 메시지가 포함됨). 이러한 객체는 그래프의 정점으로 표현되고 그들 사이의 관계는 에지로 표현됩니다. 사용자는 서로를 팔로우할 수 있으며 이것은 단방향 연결입니다(양방향인 Facebook의 "친구" 관계와 달리). 테이블에는 공개 및 비공개 두 가지 유형의 데이터가 있습니다.

*그림 6-10. 샘플 소셜 그래프*

주어진 그래프에서 다음 네 가지 조건이 충족되면 사람 B가 사람 A를 팔로우하도록 추천하고 싶다고 가정합니다:

1. A와 B는 연결되어 있지 않습니다. A는 B를 팔로우하지 않고, B는 A를 팔로우하지 않습니다.
2. A와 B는 적어도 네 개의 공통 노드가 있습니다.
3. 그 네 개의 노드 중 적어도 두 개는 테이블입니다.
4. A는 그 두 테이블의 멤버입니다.

GraphFrames 모티프 찾기 알고리즘으로 이를 표현할 수 있습니다:

```python
one_hub_connection = graph.find(
    "(a)-[ac1]->(c1); (b)-[bc1]->(c1); " +
    "(a)-[ac2]->(c2); (b)-[bc2]->(c2); " +
    "(a)-[ac3]->(c3); (b)-[bc3]->(c3); " +
    "(a)-[ac4]->(c4); (b)-[bc4]->(c4); " +
    "!(a)-[]->(b); !(b)-[]->(a)") \
    .filter("c1.type = 'table'") \
    .filter("c2.type = 'table'") \
    .filter("a.id != b.id") \
    .filter("c1.id != c2.id") \
    .filter("c2.id != c3.id") \
    .filter("c3.id != c4.id")

recommendations = one_hub_connection \
    .select("a", "b") \
    .distinct()
recommendations.show()
```

출력:
```
+--------------+--------------+
|             a|             b|
+--------------+--------------+
|[3,Med,person]|[1,Bob,person]|
|[1,Bob,person]|[3,Med,person]|
+--------------+--------------+
```

---

### Facebook 서클 (Facebook Circles)

이 섹션에서는 모티프 찾기를 사용하여 Facebook 관계를 분석합니다.

**입력**: Stanford Network Analysis Project(SNAP)의 Facebook "서클"(또는 "친구 목록") 데이터를 사용합니다.

```bash
$ wc -l stanford_fb_edges.csv stanford_fb_vertices.csv
   88,235 stanford_fb_edges.csv
    4,039 stanford_fb_vertices.csv
```

4,039개의 정점과 88,235개의 에지가 있습니다.

**그래프 구축**:

```python
>>> vertices_path = 'file:///tmp/stanford_fb_vertices.csv'
>>> vertices = spark.read \
...     .format("csv") \
...     .option("header", "true") \
...     .option("inferSchema", "true") \
...     .load(vertices_path)

>>> vertices.count()
4039

>>> edges_path = 'file:///tmp/stanford_fb_edges.csv'
>>> edges = spark.read \
...     .format("csv") \
...     .option("header", "true") \
...     .option("inferSchema", "true") \
...     .load(edges_path)

>>> edges.count()
88234

>>> from graphframes import GraphFrame
>>> graph = GraphFrame(vertices, edges)
```

**모티프 찾기**:

같은 생일을 가진 모든 연결된 정점 찾기:

```python
same_birthday = graph.find("(a)-[]->(b)") \
    .filter("a.birthday = b.birthday")
```

이 그래프의 각 정점을 통과하는 삼각형 수 세기:

```python
>>> triangle_counts = graph.triangleCount()
>>> triangle_counts.show(5, truncate=False)
+-----+---+--------+-----------+----------------+----------+---------+
|count|id |birthday|hometown_id|work_employer_id|education |education|
|     |   |        |           |                |_school_id|_year_id |
+-----+---+--------+-----------+----------------+----------+---------+
|80   |148|None    |None       |None            |None      |None     |
|361  |463|None    |None       |None            |None      |None     |
|312  |471|None    |None       |None            |52        |None     |
|399  |496|None    |None       |None            |52        |None     |
|38   |833|None    |None       |None            |None      |None     |
+-----+---+--------+-----------+----------------+----------+---------+
```

서로 연결되지 않았지만 같은 해에 같은 학교를 졸업한 "친구의 친구" 찾기:

```python
>>> from pyspark.sql.functions import col

>>> friends_of_friends = graph.find("(a)-[]->(b); (b)-[]->(c); !(a)-[]->(c)") \
...     .filter("a.education_school_id = c.education_school_id") \
...     .filter("a.education_year_id = c.education_year_id")

>>> filtered = friends_of_friends \
...     .filter("a.id != c.id") \
...     .select(col("a.id").alias("source"), "a.education_school_id",
...         "a.education_year_id", col("c.id").alias("target"),
...         "c.education_school_id", "c.education_year_id")
```

그래프에서 PageRank 알고리즘 실행:

```python
>>> page_rank = graph.pageRank(resetProbability=0.15, tol=0.01) \
...     .vertices \
...     .sort('pagerank', ascending=False)

>>> page_rank.select("id", "pagerank").show(5, truncate=False)
+----+------------------+
|id  |pagerank          |
+----+------------------+
|1911|37.59716511250488 |
|3434|37.555460465662755|
|2655|36.34549422981058 |
|1902|35.816887526732344|
|1888|27.459048061380063|
+----+------------------+
```

---

### 연결된 컴포넌트 (Connected Components)

수백만 개의 DNA 샘플과 각 샘플 쌍 간의 게놈 관계에 대한 데이터가 주어졌을 때 연결된 가족을 어떻게 찾습니까? Facebook이나 Twitter와 같은 소셜 네트워크가 주어졌을 때 연결된 커뮤니티를 어떻게 식별합니까? 이러한 문제를 해결하려면 **연결된 컴포넌트 알고리즘**을 사용할 수 있습니다.

이 알고리즘의 목표는 독립적이고 연결되지 않은 하위 그래프를 식별하는 것입니다.

**정의**: G가 정점 집합 V와 에지 집합 E로 정의된 그래프라고 하자:

```
G = (V, E)
```

V의 x에서 V의 y까지의 경로는 정점 시퀀스로 설명할 수 있습니다:

```
x = u0, u1, u2, ..., un = y
```

그래프 G가 모든 정점 쌍 사이에 경로가 있으면 **연결**되어 있다고 합니다. 따라서 그래프의 **연결된 컴포넌트**는 임의의 두 정점이 경로로 서로 연결되어 있고 상위 그래프의 추가 정점에 연결되지 않은 하위 그래프입니다.

*그림 6-11. 연결된 컴포넌트 예제*

```
Component 1:      Component 2:      Component 3:
  A ─── B           E ─── F           H
  │     │           │
  C ─── D           G
```

**Spark에서 연결된 컴포넌트**:

```python
vertices = <DataFrame-representing-vertices>
edges = <DataFrame-representing-edges>

graph = GraphFrame(vertices, edges)
connected_components = graph.connectedComponents()

connected_components \
    .groupBy('component') \
    .count() \
    .orderBy('count', ascending=False) \
    .show()

connected_components.select("id", "component") \
    .orderBy("component") \
    .show()
```

---

### 비행 데이터 분석 (Analyzing Flight Data)

이 섹션의 목적은 그래프 쿼리를 구축하고 실행하는 방법을 보여주는 것입니다.

**입력**: 정점(공항) 및 에지(비행) 데이터가 JSON 형식으로 제공됩니다.

정점 (airports.json):
```json
{"id":"ORD","City":"Chicago","State":"IL","Country":"USA"}
{"id":"LGA","City":"New York","State":"NY","Country":"USA"}
```

에지 (flightdata2018.json):
```json
{
  "id":"ATL_BOS_2018-01-01_DL_104",
  "fldate":"2018-01-01",
  "month":1,
  "carrier":"DL",
  "src":"ATL",
  "dst":"BOS",
  "depdelay":0.0,
  "dist":946.0
}
```

**그래프 구축**:

```python
>>> airports_path = '/book/code/chap06/airports.json'
>>> vertices = spark.read.json(airports_path)
>>> vertices.count()
13

>>> flights_path = '/book/code/chap06/flightdata2018.json'
>>> edges = spark.read.json(flights_path)
>>> edges.count()
282628

>>> from graphframes import GraphFrame
>>> graph = GraphFrame(vertices, edges)
```

**비행 분석 쿼리들**:

공항 수:
```python
>>> num_of_airports = graph.vertices.count()
>>> num_of_airports
13
```

비행 수:
```python
>>> num_of_flights = graph.edges.count()
>>> num_of_flights
282628
```

가장 긴 거리의 비행 경로:
```python
>>> from pyspark.sql.functions import col
>>> graph.edges \
...     .groupBy("src", "dst") \
...     .max("dist") \
...     .sort(col("max(dist)").desc()) \
...     .show(4)
+---+---+---------+
|src|dst|max(dist)|
+---+---+---------+
|MIA|SEA|   2724.0|
|SEA|MIA|   2724.0|
|BOS|SFO|   2704.0|
|SFO|BOS|   2704.0|
+---+---+---------+
```

가장 높은 평균 지연을 가진 비행 경로:
```python
>>> graph.edges \
...     .groupBy("src", "dst") \
...     .avg("depdelay") \
...     .sort(col("avg(depdelay)").desc()) \
...     .show(5)
+---+---+------------------+
|src|dst|     avg(depdelay)|
+---+---+------------------+
|ATL|EWR|25.520159946684437|
|DEN|EWR|25.232164449818622|
|MIA|SFO|24.785953177257525|
+---+---+------------------+
```

가장 많은 들어오고 나가는 비행이 있는 공항:
```python
>>> graph.degrees \
...     .orderBy(col("degree").desc()) \
...     .show(3)
+---+------+
| id|degree|
+---+------+
|ORD| 64386|
|ATL| 60382|
|LAX| 53733|
+---+------+
```

PageRank 알고리즘에 따른 가장 중요한 공항:
```python
>>> ranks = graph.pageRank(resetProbability=0.15, tol=0.01)
>>> ranks.vertices.orderBy(col("pagerank").desc()).show(3)
+-------------+-------+-----+---+------------------+
|         City|Country|State| id|          pagerank|
+-------------+-------+-----+---+------------------+
|      Chicago|    USA|   IL|ORD|1.4151923966632058|
|      Atlanta|    USA|   GA|ATL|1.3342533126163776|
|  Los Angeles|    USA|   CA|LAX| 1.197905124144182|
+-------------+-------+-----+---+------------------+
```

직항이 없는 비행 경로:
```python
>>> sub_graph = GraphFrame(graph.vertices, flight_route_count)
>>> results = sub_graph.find(
...     "(a)-[]->(b); (b)-[]->(c); !(a)-[]->(c)"
... ).filter("c.id != a.id")
>>> results.show(5)
```

최단 경로 알고리즘:
```python
>>> results = graph.shortestPaths(landmarks=["LGA"])
>>> results.show(5)
+-------------+-------+-----+---+----------+
|         City|Country|State| id| distances|
+-------------+-------+-----+---+----------+
|      Houston|    USA|   TX|IAH|[LGA -> 1]|
|    Charlotte|    USA|   NC|CLT|[LGA -> 1]|
|  Los Angeles|    USA|   CA|LAX|[LGA -> 2]|
+-------------+-------+-----+---+----------+
```

너비 우선 탐색(BFS):
```python
>>> paths = graph.bfs("id = 'LAX'", "id = 'LGA'", maxPathLength=1)
>>> paths.show()  # 직항 없음

>>> paths = graph.bfs("id = 'LAX'", "id = 'LGA'", maxPathLength=2)
>>> paths.show(4)  # 연결 비행 있음
```

---

## 요약 (Summary)

요약하면:

- Spark는 두 가지 그래프 라이브러리를 제공합니다: **GraphX**(RDD 기반) 및 **GraphFrames**(DataFrame 기반). GraphX는 그래프 및 그래프 병렬 계산을 위한 Spark의 내부 API이며 Java 및 Scala에서만 사용할 수 있습니다. GraphFrames는 Python, Scala 및 Java에서 고수준 API를 제공하는 Spark용 외부 패키지입니다. PySpark에서 사용할 수 있지만 GraphX는 그렇지 않습니다.

- **GraphFrames**가 제공하는 기능:
  - Python, Java 및 Scala API
  - "모티프 찾기"를 사용한 표현력 있는 그래프 쿼리
  - Spark SQL의 쿼리 계획 최적화기
  - 그래프 알고리즘 (PageRank, 최단 경로, 연결된 컴포넌트, 삼각형 개수 등)

다음으로 Spark가 외부 데이터 소스와 상호 작용하는 방법을 다룰 것입니다.
