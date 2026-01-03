# Chapter 5: 데이터 파티셔닝 (Partitioning Data)

파티셔닝은 "나누는 행위; 나누거나 분리하는 경계를 만들어 분리하는 것"으로 정의됩니다. 데이터 파티셔닝은 Spark, Amazon Athena, Google BigQuery와 같은 도구에서 쿼리 실행 성능을 향상시키는 데 사용됩니다. 빅데이터 솔루션을 확장하기 위해 데이터는 별도로 병렬로 관리, 액세스 및 실행할 수 있는 파티션으로 나뉩니다.

이 책의 이전 장에서 논의한 것처럼, Spark는 데이터를 파티션이라는 더 작은 청크로 나눈 다음 워커 노드의 실행기를 사용하여 병렬 방식으로(많은 파티션이 동시에 처리될 수 있음) 이러한 파티션을 처리합니다. 예를 들어, 입력에 1000억 개의 레코드가 있으면 Spark는 이를 10,000개의 파티션으로 나눌 수 있으며, 각 파티션은 약 1000만 개의 요소를 가집니다:

- 총 레코드: 100,000,000,000
- 파티션 수: 10,000
- 파티션당 요소 수: 10,000,000
- 최대 가능한 병렬 처리: 10,000

> **참고**: 기본적으로 Spark는 Java의 `Object.hashCode()` 함수를 사용하는 Hash Partitioner로 해시 기반 파티셔닝을 구현합니다.

데이터 파티셔닝은 관리성과 확장성을 개선하고, 경합을 줄이며, 성능을 최적화할 수 있습니다. 세계 모든 국가의 도시에 대한 시간별 온도 데이터(7개 대륙과 195개 국가)가 있고, 주어진 대륙, 국가 또는 국가 집합에 대한 데이터를 쿼리하고 분석하려는 목표가 있다고 가정합니다. 데이터를 적절히 파티셔닝하지 않으면 각 쿼리에 대해 전체 데이터셋을 로드, 읽기 및 매퍼와 리듀서를 적용해야 원하는 결과를 얻을 수 있습니다. 대부분의 쿼리에서는 실제로 데이터의 하위 집합만 필요하므로 이는 매우 비효율적입니다. 훨씬 빠른 접근 방식은 필요한 데이터만 로드하는 것입니다.

Spark에서 데이터 파티셔닝은 주로 작업이 독립적으로 실행될 수 있도록 병렬 처리를 위해 수행되지만, Amazon Athena 및 Google BigQuery와 같은 쿼리 도구에서는 전체 데이터셋이 아닌 데이터의 슬라이스를 분석할 수 있도록 하는 것이 목적입니다. PySpark는 이러한 도구가 효율적으로 쿼리를 수행할 수 있도록 열 이름으로 DataFrame을 물리적으로 파티셔닝하기 매우 쉽게 만듭니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 파티션 소개 (Introduction to Partitions)

데이터를 파티셔닝하면 각 쿼리에서 스캔되는 데이터 양을 제한하여 성능을 개선하고 비용을 줄일 수 있습니다. 예를 들어, 파티셔닝을 위해 Spark와 Hive를 활용하는 Amazon Athena는 모든 키로 데이터를 파티셔닝할 수 있습니다(BigQuery도 동일한 기능을 제공함). 따라서 날씨 데이터의 이전 예에서 모든 국가의 전체 데이터셋을 사용하는 대신 쿼리에 특정 폴더만 선택하고 사용할 수 있습니다.

데이터가 Spark DataFrame과 같은 테이블로 표현되는 경우 파티셔닝은 특정 열의 값을 기반으로 해당 테이블을 관련 부분으로 나누는 방법입니다. 파티셔닝은 하나 이상의 열(이러한 열을 파티션 키라고 함)을 기반으로 할 수 있습니다. 이러한 파티셔닝된 열의 값은 각 행이 저장되어야 하는 파티션을 결정하는 데 사용됩니다. 파티션을 사용하면 분석을 위해 전체 데이터셋을 로드하는 대신 데이터 슬라이스에서 쿼리를 쉽게 실행할 수 있습니다.

예를 들어, 유전체 데이터 레코드에는 총 25개의 염색체가 포함되어 있으며 {chr1, chr2, ..., chr22, chrX, chrY, chrMT}로 레이블이 지정됩니다. 대부분의 유전체 분석에서 염색체를 혼합하지 않으므로 염색체 ID별로 이 데이터를 파티셔닝하는 것이 합리적입니다. 이를 통해 원하는 염색체에 대한 데이터만 로드하여 분석 시간을 줄일 수 있습니다.

### Spark에서의 파티션 (Partitions in Spark)

HDFS 또는 Amazon S3와 같은 분산 스토리지 시스템을 사용하고 있으며 데이터가 많은 클러스터 노드에 분산되어 있다고 가정합니다. Spark 파티션은 어떻게 작동합니까?

물리적 데이터가 물리적 클러스터 전체의 파티션에 분산되어 있으므로 Spark는 각 파티션을 그림 5-1에 표시된 것처럼 메모리(및 충분한 메모리가 없는 경우 디스크)에서 높은 수준의 논리적 데이터 추상화(RDD 또는 DataFrame)로 처리합니다. Spark 클러스터는 파티션 액세스를 최적화하고 데이터 지역성을 준수하여 네트워크에서 가장 가까운 파티션을 읽습니다.

*그림 5-1. Spark에서 파티셔닝의 논리적 모델*

```
물리적 클러스터:
  Node 1: [Partition 1] [Partition 2]
  Node 2: [Partition 3] [Partition 4]
  Node 3: [Partition 5] [Partition 6]

    ↓ Spark 추상화

논리적 RDD/DataFrame:
  [Partition 1] [Partition 2] [Partition 3] [Partition 4] [Partition 5] [Partition 6]
```

Spark에서 데이터 파티셔닝의 주요 목적은 클러스터 노드의 실행기가 동시에 많은 작업을 실행하도록 하여 **최대 병렬 처리를 달성**하는 것입니다. Spark 실행기는 Spark 클러스터 관리자와 협력하여 Spark 애플리케이션 시작 시 시작됩니다. 실행기는 주어진 Spark 작업/애플리케이션에서 개별 작업을 실행하는 워커 노드 프로세스입니다.

데이터를 파티션으로 나누면 실행기가 해당 파티션을 병렬로 독립적으로 처리할 수 있으며, 각 실행기에는 작업할 자체 데이터 파티션이 할당됩니다(그림 5-2 참조). 동기화가 필요하지 않습니다.

*그림 5-2. Spark 파티셔닝 실행*

```
Executor 1 → [Partition 1] [Partition 2] [Partition 3]
Executor 2 → [Partition 4] [Partition 5] [Partition 6]
Executor 3 → [Partition 7] [Partition 8] [Partition 9]
    (병렬, 독립적 처리)
```

### 파티셔닝을 통한 최대 성능 달성

파티션이 Spark에서 최대 성능과 처리량을 달성할 수 있게 해주는 방법을 이해하기 위해, 10,000개의 파티션(각 파티션에 약 100만 개의 요소)이 있는 100억 개의 요소로 구성된 RDD가 있고 이 RDD에서 `map()` 변환을 실행하려고 한다고 상상해 보세요.

또한 51개의 노드(1개의 마스터와 50개의 워커 노드) 클러스터가 있다고 상상합니다. 마스터는 클러스터 관리자 역할을 하며 실행기가 없고, 각 워커 노드는 동시에 5개의 매퍼 함수를 실행할 수 있습니다. 이는 언제든지 5 × 50 = 250개의 매퍼가 병렬로 독립적으로 실행되며, 10,000개의 파티션이 모두 소진될 때까지 계속됩니다. 각 매퍼가 완료되면 클러스터 관리자가 새 매퍼를 할당합니다. 따라서 평균적으로 각 워커 노드는 10,000 / 250 = 40개의 파티션을 처리합니다.

이 시나리오는 모든 워커 노드가 활용되도록 보장하며, 이것이 최대 최적화를 달성하기 위한 파티셔닝 목표가 되어야 합니다. 이 시나리오에서 10,000개 대신 100개의 파티션이 있었다면 각 파티션에 약 1억 개의 요소가 있고 100 / 5 = 20개의 워커 노드만 활용되었을 것입니다. 나머지 30개의 워커 노드는 유휴 상태가 될 수 있습니다(미활용은 리소스 낭비를 나타냄).

*그림 5-3. Spark에서 데이터 파티셔닝 예제*

```
Input Data: 16개 파티션으로 분할
    [P1][P2][P3][P4][P5][P6][P7][P8][P9][P10][P11][P12][P13][P14][P15][P16]

Executor-1 (최대 3개 파티션 동시 처리):
    반복 1: P1, P2, P3
    반복 2: P7, P8, P9
    반복 3: P13, P14, P15

Executor-2 (최대 3개 파티션 동시 처리):
    반복 1: P4, P5, P6
    반복 2: P10, P11, P12
    반복 3: P16

→ 3번 반복으로 모든 파티션 처리 완료
```

### 파티셔닝 선택에 영향을 미치는 요소

Spark 컴퓨팅 환경에서 파티셔닝이 어떻게 작동하는지 살펴보겠습니다. Spark가 데이터 파일을 RDD(또는 DataFrame)로 읽을 때 RDD 크기에 관계없이 자동으로 해당 RDD를 여러 개의 더 작은 청크로 파티셔닝합니다. 그런 다음 RDD에 변환(예: `map()`, `reduceByKey()` 등)을 적용하면 변환이 각 파티션에 적용됩니다. Spark는 파티션당 단일 작업을 생성하며, 이 작업은 실행기의 JVM 내에서 실행됩니다(각 워커는 한 번에 하나의 작업을 처리할 수 있음).

다음 요소가 데이터 파티셔닝 선택에 영향을 미칩니다:

**사용 가능한 리소스**
- 작업이 실행될 수 있는 코어 수

**외부 데이터 소스**
- 로컬 컬렉션 크기, 사용된 입력 파일시스템(HDFS, S3 등)

**RDD와 DataFrame을 파생하는 데 사용된 변환**
- RDD/DataFrame이 다른 RDD/DataFrame에서 파생될 때 파티션 사용에 영향을 미치는 규칙

*그림 5-4. Spark에서 파티션된 데이터 작업*

```
Stage 1: 파티션에서 작업 실행
    Partition 1 → Task 1 → Executor JVM
    Partition 2 → Task 2 → Executor JVM
    Partition 3 → Task 3 → Executor JVM
    ...
    (모든 파티션에서 병렬로 변환 수행)
```

> **참고**: Spark의 파티션은 여러 머신에 걸쳐 있지 않습니다. 이는 각 파티션이 단일 워커 머신으로 전송되고 동일한 파티션의 튜플이 동일한 머신에 있음을 보장합니다.

적절한 파티셔닝이 데이터 분석 성능을 향상시킬 수 있는 것처럼, 부적절한 파티셔닝은 데이터 분석 성능을 저하시킬 수 있습니다. 예를 들어, 501개의 노드(1개의 마스터와 500개의 워커 노드)가 있는 Spark 클러스터가 있다고 가정합니다. 100억 개의 요소가 있는 RDD의 경우 적절한 파티션 수는 500개 이상(예: 1,000개)이어야 모든 클러스터 노드가 동시에 활용됩니다. 100개의 파티션이 있고 각 워커가 최대 2개의 작업을 수락할 수 있다면 대부분의 워커 노드(약 400개)가 유휴 상태가 되어 쓸모없게 됩니다. 워커 노드를 더 완전히 활용할수록 쿼리가 더 빨리 실행됩니다.

---

## 파티션 관리 (Managing Partitions)

Spark에는 기본 파티셔너와 사용자 정의 파티셔너가 모두 있습니다. 즉, RDD를 생성할 때 Spark가 파티션 수를 설정하도록 하거나 명시적으로 설정할 수 있습니다. 기본 경우의 파티션 수는 데이터 소스, 클러스터 크기 및 사용 가능한 리소스에 따라 다릅니다. 대부분의 경우 기본 파티셔닝이 잘 작동하지만, 경험 있는 Spark 프로그래머라면 `RDD.repartition()`, `RDD.coalesce()` 또는 `DataFrame.coalesce()` 함수를 사용하여 파티션 수를 명시적으로 설정하는 것을 선호할 수 있습니다.

Spark는 파티셔닝을 관리하기 위한 여러 함수를 제공합니다. `RDD.repartition(numPartitions)`을 사용하여 정확히 numPartitions개의 파티션을 가진 새 RDD를 반환할 수 있습니다. 이 함수는 다음 예에서 보여주는 것처럼 RDD의 병렬 처리 수준을 높이거나 낮출 수 있습니다:

```python
>>> rdd = sc.parallelize([1,2,3,4,5,6,7,8,9,10], 3)
>>> rdd.getNumPartitions()
3
>>> sorted(rdd.glom().collect())
[[1, 2, 3], [4, 5, 6], [7, 8, 9, 10]]
>>> len(rdd.repartition(2).glom().collect())
2
>>> len(rdd.repartition(5).glom().collect())
5
```

> **참고**: `RDD.glom()`은 각 파티션의 모든 요소를 리스트로 병합하여 생성된 RDD를 반환합니다.

내부적으로 `RDD.repartition()` 함수는 셔플을 사용하여 데이터를 재분배합니다. RDD의 파티션 수를 줄이는 경우 셔플 수행을 피할 수 있는 `RDD.coalesce()`를 사용하는 것이 좋습니다. `RDD.coalesce(numPartitions, shuffle=False)`는 numPartitions 파티션으로 줄어든 새 RDD를 반환합니다(두 번째 매개변수를 제공할 필요가 없으며 기본적으로 셔플이 방지됨):

```python
>>> nums = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
>>> sc.parallelize(nums, 3).glom().collect()
[[1, 2, 3], [4, 5, 6], [7, 8, 9, 10]]
>>> sc.parallelize(nums, 3).coalesce(2).glom().collect()
[[1, 2, 3], [4, 5, 6, 7, 8, 9, 10]]
```

### 기본 파티셔닝 (Default Partitioning)

RDD 또는 DataFrame의 기본 파티셔닝은 프로그래머가 파티션 수를 명시적으로 설정하지 않을 때 발생합니다. 이 경우 파티션 수는 클러스터에서 사용 가능한 데이터 및 리소스에 따라 달라집니다.

> **기본 파티션 수**
>
> 프로덕션 환경에서 대부분의 경우 기본 파티셔너가 잘 작동합니다. 모든 클러스터 노드가 활용되고 클러스터 노드/실행기가 유휴 상태가 되지 않도록 합니다.

RDD 또는 DataFrame을 생성할 때 파티션 수를 설정하는 옵션이 있습니다. 예를 들어, Python 컬렉션에서 RDD를 생성할 때 다음 API를 사용하여 파티션 수를 설정할 수 있습니다(numSlices는 생성할 파티션 또는 슬라이스 수를 나타냄):

```python
SparkContext.parallelize(collection, numSlices=None)
```

마찬가지로 `textFile()`을 사용하여 파일시스템(예: HDFS 또는 S3)에서 텍스트 파일을 읽고 RDD[String]으로 반환할 때 minPartitions 매개변수를 설정할 수 있습니다:

```python
SparkContext.textFile(name, minPartitions=None, use_unicode=True)
```

두 경우 모두 선택적 매개변수를 설정하지 않으면 Spark가 기본 파티션 수(데이터 크기 및 클러스터에서 사용 가능한 리소스 기반)로 설정합니다.

각 파티션의 요소를 표시하는 간단한 디버거 함수를 소개합니다:

```python
>>> def debug(iterator):
...     print("elements=", list(iterator))
```

RDD를 생성하고 이를 사용하여 파티션의 내용을 표시할 수 있습니다:

```python
>>> numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
>>> rdd = sc.parallelize(numbers)
>>> num_partitions = rdd.getNumPartitions()
>>> num_partitions
8
>>> rdd.foreachPartition(debug)
elements= [1]
elements= [11, 12]
elements= [4]
elements= [2, 3]
elements= [10]
elements= [8, 9]
elements= [7]
elements= [5, 6]
```

> **참고**: 이 함수는 테스트 및 교육 목적으로만 사용되며 각 파티션에 수백만 개의 요소가 포함될 수 있는 프로덕션 환경에서는 사용해서는 안 됩니다.

### 명시적 파티셔닝 (Explicit Partitioning)

이전 섹션에서 언급했듯이 프로그래머는 RDD를 생성할 때 파티션 수를 명시적으로 설정할 수도 있습니다.

> **파티션 수 설정**
>
> 프로덕션 환경에서 파티션 수를 명시적으로 설정하기 전에 데이터와 클러스터를 이해해야 합니다. 클러스터 노드/실행기가 유휴 상태가 되지 않도록 해야 합니다.

동일한 컬렉션에서 RDD를 생성하지만 생성 시 파티션 수를 지정합니다:

```python
>>> numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
>>> rdd = sc.parallelize(numbers, 3)
>>> rdd.getNumPartitions()
3
```

생성된 RDD를 디버그하고 파티션의 내용을 봅니다:

```python
>>> rdd.foreachPartition(debug)
elements= [5, 6, 7, 8]
elements= [1, 2, 3, 4]
elements= [9, 10, 11, 12]
```

이 RDD에 `mapPartitions()` 변환을 적용할 수 있습니다:

```python
>>> def adder(iterator):
...     yield sum(iterator)
...
>>> rdd.mapPartitions(adder).collect()
[10, 26, 42]
```

---

## SQL 쿼리를 위한 물리적 파티셔닝 (Physical Partitioning for SQL Queries)

이 섹션에서는 RDD 및 DataFrame 파티셔닝이 아닌 데이터의 물리적 파티셔닝에 초점을 맞춥니다. 물리적 파티셔닝은 Hive, Amazon Athena, Google BigQuery와 같은 쿼리 도구에서 사용하는 데이터에 대한 쿼리 성능을 향상시키는 기술입니다. Athena와 BigQuery는 SQL을 사용하여 데이터를 쿼리하는 서버리스 서비스입니다. SQL 쿼리가 주어지면 필드 수준에서 적절한 물리적 데이터 파티셔닝을 통해 전체 데이터셋을 읽고 분석하는 대신 데이터셋의 하나 이상의 슬라이스를 읽고, 스캔하고, 쿼리할 수 있어 쿼리 성능이 크게 향상됩니다. Spark도 다음 섹션에서 볼 수 있듯이 디스크에서 물리적 데이터 파티셔닝을 구현할 수 있습니다.

> **참고**: 특정 필드(SQL의 WHERE 절에서 사용됨)로 데이터를 파티셔닝하는 것은 Athena 또는 BigQuery로 데이터를 쿼리할 때 중요한 역할을 합니다. 스캔되는 데이터 양을 제한함으로써 쿼리 실행 속도를 크게 높이고 비용을 줄입니다. 비용은 스캔되는 데이터 양을 기반으로 하기 때문입니다.

세계 도시의 온도 데이터에 대한 이전 예를 고려하세요. 데이터를 보면 각 대륙에 국가 목록이 있고 각 국가에 도시 집합이 있음을 알 수 있습니다. 대륙, 국가, 도시별로 이 데이터를 쿼리하려면 이 세 가지 필드(continent, country, city)로 데이터를 파티셔닝하는 것이 매우 합리적입니다. 간단한 파티셔닝 솔루션은 대륙당 하나의 폴더를 만들고, 각 대륙을 국가별로 파티셔닝한 다음, 마지막으로 각 국가를 도시별로 파티셔닝하는 것입니다.

그러면 `<root-dir>/` 아래의 전체 디렉토리 구조를 스캔하는 대신 다음 쿼리:

```sql
SELECT <some-fields-from-my_table>
    FROM my_table
       WHERE continent = 'north_america'
         AND country = 'usa'
         AND city = 'Cupertino'
```

다음만 스캔합니다:

```
<root-dir>/continent=north_america/country=usa/city=Cupertino
```

이 예에서 알 수 있듯이 파티셔닝을 통해 전체 데이터셋이 아닌 데이터의 매우 제한된 부분만 스캔할 수 있습니다. 예를 들어, 미국과 관련된 쿼리가 있는 경우 195개의 모든 폴더를 스캔하는 대신 하나의 폴더만 스캔하면 됩니다. 빅데이터 분석에서 디렉토리별로 데이터를 파티셔닝하는 것은 관계형 테이블과 같은 인덱싱 메커니즘이 없기 때문에 매우 효과적입니다. 실제로 파티셔닝을 매우 간단한 인덱싱 메커니즘으로 생각할 수 있습니다. 파티셔닝을 통해 각 쿼리에서 스캔되는 데이터 양을 제한하여 성능을 개선하고 비용을 줄일 수 있습니다.

### Amazon Athena에서 파티셔닝된 테이블 생성

세계 온도 데이터셋이 주어지면 Amazon Athena에서 다음과 같이 파티셔닝된 테이블을 만들 수 있습니다:

```sql
CREATE EXTERNAL TABLE world_temperature(
  day_month_year DATE,
  temperature DOUBLE
)
PARTITIONED BY (
  continent STRING,     -- 먼저 대륙별로 파티셔닝
  country STRING,       -- 그 다음 국가별로 파티셔닝
  city STRING           -- 마지막으로 도시별로 파티셔닝
)
STORED AS PARQUET
LOCATION s3://<bucket-name>/dev/world_temperature/
tblproperties ("parquet.compress"="SNAPPY");
```

이 테이블을 쿼리하고 WHERE 절에서 파티션을 지정하면 Amazon Athena는 해당 파티션의 데이터만 스캔합니다.

*그림 5-5. 파티셔닝된 데이터 쿼리*

연도, 월, 일별로 이 데이터를 쿼리하려면 동일한 데이터를 다른 형태로 파티셔닝할 수 있습니다. 여기서 파티션 필드는 year, month, day입니다:

```sql
CREATE EXTERNAL TABLE world_temperature_by_date(
  day_month_year DATE,
  continent STRING,
  country STRING,
  city STRING,
  temperature DOUBLE
)
PARTITIONED BY (
  year INTEGER,    -- 먼저 연도별로 파티셔닝
  month INTEGER,   -- 그 다음 월별로 파티셔닝
  day INTEGER      -- 마지막으로 일별로 파티셔닝
)
STORED AS PARQUET
LOCATION s3://<bucket-name>/dev/world_temperature_by_date/
tblproperties ("parquet.compress"="SNAPPY");
```

이 새 스키마로 다음과 같은 SQL 쿼리를 실행할 수 있습니다:

```sql
SELECT <some-fields>
    FROM world_temperature_by_date
       WHERE year = 2020
         AND month = 8
         AND day = 16
```

이 예에서 알 수 있듯이 데이터를 효과적으로 파티셔닝하려면 테이블(즉, 테이블로 표현된 데이터)에 대해 실행할 쿼리를 이해해야 합니다.

*그림 5-6. 연도/월/일별로 파티셔닝된 데이터 쿼리*

```
<root-dir>/
    year=2018/
        month=1/
            day=1/
            day=2/
            ...
        month=2/
        ...
    year=2019/
        month=1/
        ...
    year=2020/
        ...
```

---

## Spark에서 데이터의 물리적 파티셔닝 (Physical Partitioning of Data in Spark)

Spark는 데이터의 물리적 파티셔닝을 위한 간단한 DataFrame API를 제공합니다. 예제 데이터에 대한 DataFrame을 df로 나타내며 레코드 형식은 다음과 같습니다:

```
<customer_id><,><date><,><transaction_id><,><amount>
<date> = <day></><month></><year>
```

`DataFrameWriter.partitionBy()` 메서드를 사용하여 텍스트 형식(행 기반) 또는 Parquet(열 기반)과 같은 바이너리 형식으로 데이터를 물리적으로 파티셔닝할 수 있습니다.

### 텍스트 형식으로 파티셔닝

다음 코드 스니펫은 데이터(DataFrame으로 표현됨)를 연도 및 월별로 텍스트 형식으로 파티셔닝하는 방법을 보여줍니다.

먼저 네 개의 열이 있는 DataFrame을 만듭니다:

```python
# df: 네 개의 열이 있는 DataFrame:
#   <customer_id>
#   <date> (DAY/MONTH/YEAR로)
#   <transaction_id>
#   <amount>
df = spark.read.option("inferSchema", "true") \
    .csv(input_path) \
    .toDF('customer_id', 'date', 'transaction_id', 'amount')
```

다음으로 두 개의 새 열(year 및 month)을 추가합니다:

```python
df2 = df.withColumn("year", get_year(df.date)) \
        .withColumn("month", get_month(df.date))
```

마지막으로 연도 및 월별로 파티셔닝한 다음 DataFrame을 작성하고 저장합니다:

```python
df2.write \
    .partitionBy("year", "month") \
    .text(output_path)
```

- `write`: DataFrameWriter 객체를 가져옵니다.
- `partitionBy()`: 원하는 열로 데이터를 파티셔닝합니다.
- `text()`: 각 파티션을 텍스트 파일로 저장합니다.

### Parquet 형식으로 파티셔닝

Parquet 형식으로 데이터를 파티셔닝하면 몇 가지 장점이 있습니다: Parquet은 데이터를 열 형식으로 저장하므로 텍스트 데이터보다 데이터 집계를 더 빠르게 수행할 수 있으며 Parquet은 메타데이터도 저장합니다. 프로세스는 동일하지만 DataFrameWriter 클래스의 `text()` 함수 대신 `parquet()` 함수를 사용합니다:

```python
# 데이터 파티셔닝
df2.write.partitionBy('year', 'month') \
    .parquet(output_path)
```

원하는 경우 ORC 또는 CarbonData와 같은 다른 열 형식으로도 데이터를 파티셔닝할 수 있습니다. 파티션당 단일 파티셔닝된 파일만 만들려면 파티셔닝 전에 데이터를 다시 파티셔닝할 수 있습니다. Spark의 `repartition(numPartitions, *cols)` 함수는 주어진 파티셔닝 표현식으로 파티셔닝된 새 DataFrame을 반환합니다. 결과 DataFrame은 해시 파티셔닝됩니다.

예를 들어, 파티션('year', 'month')당 단일 출력 파일을 만듭니다:

```python
# 데이터 파티셔닝
df2.repartition('year', 'month') \
    .write.partitionBy('year', 'month') \
    .parquet(output_path)
```

출력 경로를 검사하여 데이터의 물리적 파티셔닝을 볼 수 있습니다:

```bash
$ ls -lR /tmp/output
-rw-r--r-- ...     0 Feb 11 21:04 _SUCCESS
drwxr-xr-x ... 192 Feb 11 21:04 year=2018
drwxr-xr-x ... 160 Feb 11 21:04 year=2019
/tmp/output/year=2018:
drwxr-xr-x ... 128 Feb 11 21:04 month=10
drwxr-xr-x ... 128 Feb 11 21:04 month=12
drwxr-xr-x ... 128 Feb 11 21:04 month=3
drwxr-xr-x ... 128 Feb 11 21:04 month=9
/tmp/output/year=2018/month=10:
-rw-r--r-- ... 1239 Feb 11 21:04 part-00000...snappy.parquet
/tmp/output/year=2018/month=12:
total 8
-rw-r--r-- ... 1372 Feb 11 21:04 part-00000...snappy.parquet
...
```

---

## 파티셔닝된 데이터 쿼리 방법 (How to Query Partitioned Data)

쿼리 성능을 최적화하려면 SQL WHERE 절에 물리적으로 파티셔닝된 열을 포함해야 합니다. 예를 들어, 데이터를 ("year", "month", "day")로 파티셔닝한 경우 다음은 최적화된 쿼리가 됩니다:

```sql
-- year = 2012에 대한 데이터 쿼리
SELECT <some-columns>
    FROM <table-name>
       WHERE year = 2012

-- year = 2012 및 month = 7에 대한 데이터 쿼리
SELECT <some-columns>
    FROM <table-name>
       WHERE year = 2012
         AND month = 7
```

WHERE 절은 쿼리 엔진이 전체 데이터셋이 아닌 데이터 슬라이스를 분석하도록 안내합니다. 파티셔닝되지 않은 열을 쿼리하면 전체 데이터셋을 로드합니다.

### Amazon Athena 예제

SQL을 사용하여 Athena에서 데이터에 액세스하고 쿼리하려면 다음 간단한 단계를 구현해야 합니다:

**1. 실행할 쿼리 유형을 고려하고 그에 따라 데이터를 파티셔닝합니다.**

예를 들어, 게놈 데이터로 작업하고 SQL 쿼리가 다음과 같이 보인다면:

```sql
SELECT *
    FROM genome_table
       WHERE chromosome = 'chr7' AND ....
```

그러면 chromosome 열로 데이터를 파티셔닝해야 합니다. 데이터를 DataFrame으로 로드(chromosome 열 포함)한 다음 chromosome별로 파티셔닝하고 S3에 Parquet 형식으로 저장합니다:

```python
# DataFrame 생성
df = <dataframe-includes-chromosome-column>

# 출력 위치 정의
s3_output_path = 's3://genomics_bucket01:/samples/'

# chromosome 열로 데이터 파티셔닝
# 하고 Parquet 형식으로 저장
df.repartition("chromosome") \
    .write.mode("append") \
    .partitionBy("chromosome") \
    .parquet(s3_output_path)
```

**2. 다음으로, 이전 단계에서 정의한 것과 동일한 S3 위치를 지정하여 스키마를 정의합니다:**

```sql
CREATE EXTERNAL TABLE `genome_table`(
  `sample_barcode` string,
  `allelecount` int,
  ...
)
PARTITIONED BY (
  `chromosome`
)
STORED AS PARQUET
LOCATION 's3://genomics_bucket01:/samples/'
tblproperties ("parquet.compress"="SNAPPY");
```

chromosome 열은 PARTITIONED BY 섹션에 정의된 데이터 필드입니다.

**3. 스키마가 준비되면 실행할 수 있습니다(Amazon Athena에서 사용하는 메타데이터가 생성됨).**

**4. 파티션을 로드합니다:**

```sql
MSCK REPAIR TABLE genome_table;
```

**5. 파티션이 준비되면 다음과 같은 SQL 쿼리를 실행할 수 있습니다:**

```sql
SELECT sum(allelecount)
    FROM genome_table
       WHERE chromosome = 'chr7';
```

chromosome 열로 데이터를 파티셔닝했으므로 이 SQL 쿼리에 대해 `chromosome=chr7` 디렉토리만 읽기/스캔됩니다.

---

## 요약 (Summary)

Spark에서 파티셔닝은 데이터(RDD 또는 DataFrame으로 표현됨)를 여러 파티션으로 분할하는 프로세스로, 변환을 병렬로 실행하여 데이터 분석 작업을 더 빠르게 완료할 수 있습니다. 다운스트림 시스템에서 더 빠르게 읽을 수 있도록 파티셔닝된 데이터를 파일시스템의 여러 하위 디렉토리에 작성할 수도 있습니다.

요약하면:

- **물리적 데이터 파티셔닝**은 데이터(RDD 또는 DataFrame으로 표현됨)를 데이터 필드/열별로 더 작은 조각(청크)으로 파티셔닝하여 더 세분화된 수준에서 데이터를 관리하고 액세스하는 것을 포함합니다.

- **데이터 파티셔닝**을 통해 대량의 데이터를 저장하는 비용을 줄이고 빅데이터셋의 처리 속도를 높일 수 있습니다.

- Amazon Athena 및 Google BigQuery와 같은 **서버리스 서비스를 사용**할 때 SQL 쿼리의 WHERE 절에서 주로 사용되는 필드/열별로 데이터를 파티셔닝해야 합니다. 수행할 쿼리 유형을 이해하고 그에 따라 데이터를 파티셔닝하는 것이 중요합니다.

- 간단히 말해서, 데이터 파티셔닝은 다음과 같은 이점을 제공합니다:
  - **쿼리 성능과 관리성 향상**: 주어진 쿼리에 대해 쿼리 절을 기반으로 관련 데이터 슬라이스만 분석합니다.
  - **데이터 쿼리 비용 감소**: 비용은 스캔되는 데이터 양을 기반으로 합니다.
  - **일반적인 ETL 작업 단순화**: 파티션을 기반으로 데이터를 탐색하고 볼 수 있습니다.
  - **임시 쿼리를 더 쉽고 빠르게**: 전체 데이터셋 대신 데이터 슬라이스를 분석할 수 있습니다.
  - **관계형 데이터베이스 테이블의 부분 인덱싱 시뮬레이션** 가능.

다음으로 그래프 알고리즘을 살펴보겠습니다.
