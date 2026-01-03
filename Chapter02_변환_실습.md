# Chapter 2: 변환 실습 (Transformations in Action)

이 장에서는 데이터 요약 디자인 패턴의 맥락에서 가장 중요한 Spark 변환(매퍼와 리듀서)을 탐구하고, 특정 문제에 대해 특정 변환을 선택하는 방법을 살펴봅니다.

보시다시피, 주어진 문제(여기서는 DNA 염기 카운트 문제를 사용할 것입니다)에 대해 서로 다른 Spark 변환을 사용하는 여러 가능한 PySpark 솔루션이 있지만, 이러한 변환의 효율성은 구현과 셔플 프로세스(키별 값 그룹화가 발생할 때)로 인해 다릅니다. DNA 염기 카운트 문제는 고전적인 단어 수 세기 문제(파일/문서 집합에서 고유 단어의 빈도 찾기)와 매우 유사하지만, DNA 염기 카운팅에서는 DNA 문자(A, T, C, G)의 빈도를 찾는다는 차이가 있습니다.

이 문제를 선택한 이유는 이를 해결하면서 데이터 요약에 대해 배울 수 있기 때문입니다. 데이터 요약은 대량의 정보(여기서는 DNA 데이터 문자열/시퀀스)를 훨씬 작은 유용한 정보 집합(DNA 문자의 빈도)으로 압축하는 것입니다.

이 장에서는 DNA 염기 카운트 문제를 해결하기 위해 다른 매퍼와 리덕션을 사용하는 세 가지 완전한 엔드투엔드 PySpark 솔루션을 제공합니다. 그들 간의 성능 차이를 논의하고 데이터 요약 디자인 패턴을 탐구할 것입니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## DNA 염기 카운트 예제 (The DNA Base Count Example)

이 장 예제의 목적은 주어진 DNA 문자열/시퀀스 집합에서 DNA 염기를 세는 것입니다. 걱정하지 마세요, 이 예제를 이해하기 위해 DNA, 생물학 또는 유전체학 전문가가 될 필요는 없습니다. 기본 사항만 다루겠습니다.

인간 DNA는 약 30억 개의 염기로 구성되며, 그 염기의 99% 이상이 모든 사람에서 동일합니다. DNA 염기 카운팅을 이해하려면 먼저 DNA 문자열을 이해해야 합니다. DNA 문자열은 알파벳 {A, C, G, T}로 구성되며, 이 기호들은 아데닌(A), 시토신(C), 구아닌(G), 티민(T) 염기를 나타냅니다. 우리의 DNA는 DNA 문자열 집합으로 구성됩니다. 우리가 답하고자 하는 질문은 DNA 문자열 집합에서 각 염기 문자가 몇 번 발생하는가입니다.

예를 들어, DNA 문자열 "AAATGGCATTA"가 있고 이 문자열에서 염기 A가 몇 번 발생하는지 묻는다면 답은 5입니다. 염기 T가 몇 번 발생하는지 묻는다면 답은 3입니다. 따라서 대소문자를 무시하고 각 염기 문자의 발생 횟수를 세고자 합니다. DNA 기계가 대문자와 소문자를 생성할 수 있으므로 모두 소문자로 변환할 것입니다.

이 문제에 대해 강력하고 효율적인 Spark 변환의 다양한 조합을 사용하는 세 가지 별개의 솔루션을 제공할 것입니다. 모든 솔루션이 동일한 결과를 생성하더라도 사용된 변환으로 인해 성능이 다를 것입니다.

그림 2-1은 Spark를 사용하여 DNA 염기 카운트 문제를 해결하는 과정을 보여줍니다. 각 솔루션에 대해 PySpark API(일련의 Spark 변환 및 액션)를 사용하여 Python으로 드라이버 프로그램을 작성하고 Spark 클러스터에 프로그램을 제출합니다. 모든 솔루션은 입력(곧 정의될 FASTA 파일 형식)을 읽고 딕셔너리를 생성합니다. 여기서 키는 DNA 문자이고 값은 관련 빈도입니다.

*그림 2-1. DNA 염기 카운트 문제 해결*

```
입력 (FASTA 파일)
    ↓
Spark 변환 (map, flatMap, reduceByKey)
    ↓
출력 (DNA 문자 빈도)
```

**표 2-1. DNA 염기 카운트 문제 솔루션**

|  | 솔루션 1 | 솔루션 2 | 솔루션 3 |
|--|---------|---------|---------|
| 프로그램 | dna_bc_ver_1.py | dna_bc_ver_2.py | dna_bc_ver_3.py |
| 디자인 패턴 | 기본 MapReduce | In-mapper combiner | Mapping partitions |
| 변환 | textFile() | textFile() | textFile() |
|  | flatMap() | flatMap() | mapPartitions() |
|  | reduceByKey() | reduceByKey() | reduceByKey() |

**표 2-2. 세 솔루션의 성능**

| 입력 데이터 (바이트) | 버전 1 | 버전 2 | 버전 3 |
|---------------------|--------|--------|--------|
| 253,935,557 | 72초 | 27초 | 18초 |
| 1,095,573,358 | 258초 | 79초 | 57초 |

이 기본 성능 표는 무엇을 알려줍니까? PySpark 애플리케이션을 작성할 때 많은 선택권이 있습니다. 어떤 변환이나 액션을 사용할지에 대한 엄격한 규칙은 없습니다. 이는 데이터와 프로그램의 구체적인 사항에 따라 달라집니다. 일반적으로 PySpark 애플리케이션을 작성할 때 동일한 결과를 생성하는 다양한 변환 및 액션 배열 중에서 선택할 수 있습니다. 그러나 이러한 모든 배열이 동일한 성능을 가져오지는 않습니다.

예를 들어, 대규모 (key, value) 쌍 집합의 경우 `reduceByKey()` 또는 `combineByKey()`를 사용하는 것이 일반적으로 `groupByKey()`와 `mapValues()` 조합을 사용하는 것보다 더 효율적입니다. 셔플링 시간을 줄이기 때문입니다. RDD가 `RDD[(String, Integer)]`(각 요소가 (키-문자열, 값-정수) 쌍인 RDD)인 경우:

```python
# rdd: RDD[(String, Integer)]
rdd.groupByKey().mapValues(lambda values: sum(values))
```

이것은 다음과 동일한 결과를 생성합니다:

```python
# rdd: RDD[(String, Integer)]
rdd.reduceByKey(lambda x, y: x+y)
```

그러나 `groupByKey()` 연산은 전체 데이터셋을 클러스터 네트워크를 통해 전송합니다(큰 성능 페널티 발생). 반면 `reduceByKey()` 연산은 각 파티션의 각 키에 대해 로컬 합계를 계산하고 셔플링 후 해당 로컬 합계를 더 큰 합계로 결합합니다. 따라서 `reduceByKey()`는 `groupByKey()`보다 클러스터 네트워크를 통해 훨씬 적은 데이터를 전송합니다.

---

## DNA 염기 카운트 문제 (The DNA Base Count Problem)

이 예제의 목표는 주어진 DNA 시퀀스 집합에서 문자 A, T, C, G, N(N 문자는 A, T, C, G 이외의 모든 문자, 즉 오류를 나타냄)의 빈도(또는 백분율)를 찾는 것입니다. 앞서 언급했듯이 {'A', 'T', 'C', 'G'}는 DNA와 관련된 네 가지 질소 염기를 나타냅니다.

DNA 시퀀스는 매우 클 수 있습니다. 예를 들어 인간 게놈은 30억 개의 DNA 염기 쌍으로 구성되며 대문자와 소문자를 모두 포함할 수 있습니다. 일관성을 위해 모든 문자를 소문자로 변환합니다.

**표 2-3. DNA 염기 카운트 예제 ("ACGGGTACGAAT" 시퀀스)**

| 염기 | 카운트 |
|------|--------|
| a | 4 |
| t | 2 |
| c | 2 |
| g | 4 |
| n | 0 |
| z | 1 (처리된 DNA 시퀀스의 총 수) |

### FASTA 형식

DNA 시퀀스는 FASTA와 FASTQ를 포함한 다양한 형식으로 표현될 수 있습니다. 이들은 입력이 텍스트 파일로 제공되는 인기 있는 텍스트 기반 형식입니다. 우리 솔루션은 FASTA 파일을 읽기가 훨씬 쉽기 때문에 FASTA 형식만 처리합니다.

FASTA 형식의 시퀀스 파일은 많은 DNA 시퀀스를 포함할 수 있습니다. 각 시퀀스는 한 줄 설명으로 시작하고 그 다음에 한 줄 이상의 시퀀스 데이터가 옵니다. FASTA 형식 사양에 따르면 설명 줄은 첫 번째 열에서 보다 큼 기호(>)로 시작해야 합니다.

### 샘플 데이터

테스트 케이스로 sample.fasta 파일을 사용합니다:

```
$ cat sample.fasta
>seq1
cGTAaccaataaaaaaacaagcttaacctaattc
>seq2
agcttagTTTGGatctggccgggg
>seq3
gcggatttactcCCCCCAAAAANNaggggagagcccagataaatggagtctgtgcgtccaca
gaattcgcacca
AATAAAACCTCACCCAT
agagcccagaatttactcCCC
>seq4
gcggatttactcaggggagagcccagGGataaatggagtctgtgcgtccaca
gaattcgcacca
```

---

## DNA 염기 카운트 솔루션 1

첫 번째 버전은 DNA 염기 카운트 문제에 대한 매우 기본적인 솔루션입니다. 고수준 워크플로우는 그림 2-2에 나와 있습니다.

*그림 2-2. DNA 염기 카운트 솔루션*

세 가지 간단한 단계로 구성됩니다:

1. FASTA 입력 데이터를 읽고 RDD[String]을 생성합니다. 각 RDD 요소는 FASTA 레코드입니다(주석 줄이거나 실제 DNA 시퀀스일 수 있음).

2. 매퍼 함수를 정의합니다: FASTA 레코드의 모든 DNA 문자에 대해 (dna_letter, 1) 쌍을 내보냅니다. 여기서 dna_letter는 {A, T, C, G}에 있고 1은 빈도입니다(단어 수 세기 솔루션과 유사).

3. 모든 DNA 문자에 대한 빈도를 합산합니다(리덕션 단계). 각 고유 dna_letter에 대해 모든 빈도를 그룹화하고 더합니다.

### 단계 1: 입력에서 RDD[String] 생성

`SparkContext.textFile()` 함수는 FASTA 텍스트 기반 형식의 입력에 대한 RDD[String]을 생성하는 데 사용됩니다. `textFile()`은 HDFS, Amazon S3, 로컬 파일시스템 또는 Hadoop 지원 파일시스템 URI에서 텍스트 파일을 읽고 RDD[String]으로 반환할 수 있습니다.

SparkSession 사용:
```python
>>> # spark: SparkSession 인스턴스
>>> input_path = "./code/chap02/sample.fasta"
>>> records_rdd = spark.read.text(input_path).rdd.map(lambda r: r[0])
```

또는 SparkContext 사용:
```python
>>> input_path = "./code/chap02/sample.fasta"
>>> # 'spark'를 SparkSession 인스턴스로 설정
>>> sc = spark.sparkContext
>>> records_rdd = sc.textFile(input_path)
```

두 번째 옵션이 더 효율적이고 쉽습니다. 첫 번째는 먼저 DataFrame을 생성한 다음 RDD로 변환하고 결국 또 다른 매퍼 변환을 수행하기 때문에 덜 효율적입니다.

생성된 RDD의 내용 확인:
```python
>>> records_rdd.collect()
[
  u'>seq1',
  u'cGTAaccaataaaaaaacaagcttaacctaattc',
  u'>seq2',
  u'agcttagTTTGGatctggccgggg',
  u'>seq3',
  u'gcggatttactcCCCCCAAAAANNaggggagagcccagataaatggagtctgtgcgtccaca',
  u'gaattcgcacca',
  u'AATAAAACCTCACCCAT',
  u'agagcccagaatttactcCCC',
  u'>seq4',
  u'gcggatttactcaggggagagcccagGGataaatggagtctgtgcgtccaca',
  u'gaattcgcacca'
]
```

> **참고**: `RDD.collect()` 메서드는 콘텐츠를 String 객체 목록으로 가져와 표시하는 데 사용됩니다. Chapter 1에서 언급했듯이 대규모 RDD에는 `collect()`를 사용하면 안 됩니다. OOM 오류가 발생할 수 있습니다. RDD의 처음 N개 요소만 보려면 `RDD.take(N)`을 사용하세요.

### 단계 2: 매퍼 함수 정의

RDD 요소를 (dna_letter, 1) 쌍 집합으로 매핑하려면 `flatMap()` 변환에 전달할 Python 함수를 정의해야 합니다. `flatMap()`은 1-to-many 변환입니다. 먼저 소스 RDD의 모든 요소에 함수를 적용한 다음 결과를 평탄화하여 새 RDD를 반환합니다.

예를 들어, `flatMap()` 변환에 전달하는 Python 함수가 [V1, V2, V3] 리스트를 반환하면 세 개의 대상 RDD 요소 V1, V2, V3로 평탄화됩니다:

```
1. 반복 가능한 리스트 생성:
   single_RDD_element() -> [V1, V2, V3]
2. 리스트를 여러 요소로 평탄화:
   [V1, V2, V3] -> V1, V2, V3
```

`process_FASTA_record()` 함수 정의:

```python
# 매개변수: fasta_record: String (단일 FASTA 레코드)
#
# 출력: (key, value) 쌍의 리스트, 
#       key는 dna_letter이고 value는 빈도
#
def process_FASTA_record(fasta_record):
    key_value_list = []
    
    if (fasta_record.startswith(">")):
        # z는 FASTA 시퀀스 수를 셉니다
        key_value_list.append(("z", 1))
    else:
        chars = fasta_record.lower()
        for c in chars:
            key_value_list.append((c, 1))
    
    print(key_value_list)
    return key_value_list
#end-def
```

- 빈 리스트를 생성하고 (key, value) 쌍을 추가합니다
- 시퀀스 수를 세기 위해 (z, 1)을 추가합니다
- DNA 문자에 대해 (c, 1)을 추가합니다
- (key, value) 쌍의 리스트를 반환하면 `flatMap()` 변환에 의해 평탄화됩니다

`flatMap()` 변환 적용:

```python
>>> # rec은 records_rdd의 요소를 참조
>>> pairs_rdd = records_rdd.flatMap(lambda rec: process_FASTA_record(rec))
```

또는 람다 표현식 없이:
```python
>>> pairs_rdd = records_rdd.flatMap(process_FASTA_record)
```

예를 들어, records_rdd의 요소가 DNA 시퀀스 "gaattcg"를 포함하면 다음 (key, value) 쌍으로 평탄화됩니다:
```
(g, 1)
(a, 1)
(a, 1)
(t, 1)
(t, 1)
(c, 1)
(g, 1)
```

records_rdd의 요소가 >seq를 포함하면 다음으로 평탄화됩니다:
```
(z, 1)
```

### 단계 3: DNA 문자의 빈도 찾기

`pairs_rdd`는 이제 키가 DNA 문자이고 값이 빈도(1)인 (key, value) 쌍 집합을 포함합니다. 다음으로 `pairs_rdd`에 `reduceByKey()` 변환을 적용하여 모든 DNA 문자에 대한 집계 빈도를 찾습니다.

`reduceByKey()` 변환은 결합적이고 교환적인 리듀스 함수(여기서는 덧셈을 리덕션 함수로 사용)를 사용하여 각 고유 키에 대한 값을 병합합니다.

예를 들어, 키 K에 RDD에 5개의 쌍 (K, 2), (K, 3), (K, 6), (K, 7), (K, 8)이 있으면 `reduceByKey()` 변환은 이 5개의 쌍을 단일 쌍 (K, 26)으로 변환합니다 (2 + 3 + 6 + 7 + 8 = 26이므로).

두 파티션에 저장된 경우:
```
Partition-1: {(K, 2), (K, 3)}
   (K, 2), (K, 3) => (K, 2+3) = (K, 5)
   Partition-1 결과: (K, 5)

Partition-2: {(K, 6), (K, 7), (K, 8)}
   (K, 6), (K, 7) => (K, 6+7) = (K, 13)
   (K, 8), (K, 13) => (K, 8+13) = (K, 21)
   Partition-2 결과: (K, 21)

파티션 병합:
   => (K, 5), (K, 21)
   => (K, 5+21) = (K, 26)
   
   최종 결과: (K, 26)
```

최종 결과 생성:
```python
# x와 y는 동일한 키의 빈도를 참조
# source: pairs_rdd: RDD[(String, Integer)]
# target: frequencies_rdd: RDD[(String, Integer)]
frequencies_rdd = pairs_rdd.reduceByKey(lambda x, y: x+y)
```

출력 확인:
```python
frequencies_rdd.collect()
[
  (u'a', 73),
  (u'c', 61),
  (u't', 45),
  (u'g', 53),
  (u'n', 2),
  (u'z', 4)
]
```

또는 해시 맵으로 반환:
```python
>>> frequencies_rdd.collectAsMap()
{
  u'a': 73,
  u'c': 61,
  u't': 45,
  u'g': 53,
  u'n': 2,
  u'z': 4
}
```

`groupByKey()`를 사용한 대안 (덜 효율적):
```python
grouped_rdd = pairs_rdd.groupByKey()
frequencies_rdd = grouped_rdd.mapValues(lambda values: sum(values))
frequencies_rdd.collect()
```

### 솔루션 1의 장단점

**장점:**
- 제공된 솔루션이 작동하고 간단합니다. Spark의 `map()`과 `reduceByKey()` 변환으로 최소한의 코드를 사용합니다.
- `reduceByKey()`를 사용하여 모든 (key, value) 쌍을 줄이므로 확장성 문제가 없습니다. 이 변환은 모든 워커 노드에서 자동으로 combine() 최적화(로컬 집계)를 수행합니다.

**단점:**
- 이 솔루션은 많은 수의 (key, value) 쌍(입력의 각 문자에 대해 하나씩)을 내보내므로 메모리 문제가 발생할 수 있습니다.
- 많은 수의 (key, value) 쌍을 내보내면 네트워크에 높은 부하가 걸리고 셔플 시간이 길어지므로 성능이 최적이 아닙니다.

---

## DNA 염기 카운트 솔루션 2

솔루션 2는 솔루션 1의 개선된 버전입니다. 솔루션 1에서는 입력 DNA 시퀀스의 각 DNA 문자에 대해 (dna_letter, 1) 쌍을 내보냈습니다. FASTA 시퀀스는 매우 길 수 있으며 DNA 문자당 여러 (dna_letter, 1) 쌍이 있을 수 있습니다.

이 버전에서는 매퍼가 내보내는 중간 (key, value) 쌍 수를 줄이기 위해 **in-mapper combining 최적화**(Chapter 10에서 훨씬 더 깊이 논의되는 디자인 패턴)를 수행합니다. (dna_letter, 1) 쌍을 해시 맵(해시 테이블에 저장된 (key, value) 쌍의 비정렬 컬렉션, 키는 고유)에 집계한 다음 해시 맵을 리스트로 평탄화하고 마지막으로 빈도를 집계합니다.

**표 2-4. 시퀀스 "aaatttcggggaa"에 대해 내보내진 (key, value) 쌍**

| 솔루션 1 | 솔루션 2 |
|---------|---------|
| (a, 1) | (a, 5) |
| (a, 1) | (t, 3) |
| (a, 1) | (c, 1) |
| (t, 1) | (g, 4) |
| (t, 1) | |
| (t, 1) | |
| (c, 1) | |
| (g, 1) | |
| (g, 1) | |
| (g, 1) | |
| (g, 1) | |
| (a, 1) | |
| (a, 1) | |

이 솔루션의 장점은 훨씬 적은 수의 (key, value) 쌍을 내보내므로 클러스터 네트워크 트래픽이 줄어들고 프로그램의 전체 성능이 향상된다는 것입니다.

솔루션 2 요약:

1. FASTA 입력 데이터를 읽고 RDD[String]을 생성합니다. 이 단계는 솔루션 1과 동일합니다.

2. 모든 FASTA 레코드에 대해 HashMap[Key, Value](딕셔너리 또는 해시 테이블)를 생성합니다. 키는 DNA 문자이고 값은 해당 문자의 집계된 빈도입니다. 그런 다음 해시 맵을 (`flatMap()` 사용) (key, value) 쌍 리스트로 평탄화합니다. 이 단계는 솔루션 1과 다르며 더 적은 (key, value) 쌍을 내보낼 수 있습니다.

3. 각 DNA 문자에 대해 모든 빈도를 집계하고 합산합니다. 이것은 리덕션 단계이며 솔루션 1과 동일합니다.

*그림 2-3. DNA 염기 카운트 솔루션 2*

### 단계 1: 입력에서 RDD[String] 생성

```python
>>> # spark: SparkSession 인스턴스
>>> input_path = "./code/chap02/sample.fasta"
>>> records_rdd = spark.sparkContext.textFile(input_path)
```

### 단계 2: 매퍼 함수 정의

`process_FASTA_as_hashmap` 함수 정의:

```python
# 매개변수: fasta_record: String, 단일 FASTA 레코드
# 출력: (dna_letter, frequency) 리스트
#
from collections import defaultdict

def process_FASTA_as_hashmap(fasta_record):
    if (fasta_record.startswith(">")):
        return [("z", 1)]
    
    hashmap = defaultdict(int)
    chars = fasta_record.lower()
    for c in chars:
        hashmap[c] += 1
    #end-for
    print("hashmap=", hashmap)
    
    key_value_list = [(k, v) for k, v in hashmap.items()]
    print("key_value_list=", key_value_list)
    return key_value_list
#end-def
```

- `>` 는 DNA 시퀀스의 주석 줄을 나타냅니다
- dict[String, Integer]를 생성합니다
- DNA 문자를 집계합니다
- 딕셔너리를 (dna_letter, frequency) 쌍 리스트로 평탄화합니다

`flatMap()` 변환 적용:
```python
>>> # source: records_rdd (RDD[String])
>>> # target: pairs_rdd (RDD[(String, Integer)])
>>> pairs_rdd = records_rdd.flatMap(lambda rec: process_FASTA_as_hashmap(rec))
```

예를 들어, records_rdd 요소가 'gggggaaattccccg'를 포함하면:
```
(g, 6)
(a, 3)
(t, 2)
(c, 4)
```

### 단계 3: DNA 문자의 빈도 찾기

```python
# x와 y는 동일한 키의 빈도를 참조
frequencies_rdd = pairs_rdd.reduceByKey(lambda x, y: x+y)
frequencies_rdd.collect()
[
  (u'a', 73),
  (u'c', 61),
  (u't', 45),
  (u'g', 53),
  (u'n', 2),
  (u'z', 4)
]
```

### 솔루션 2의 장단점

**장점:**
- 제공된 솔루션이 작동하고 간단하며 반효율적입니다. 입력 레코드당 딕셔너리를 생성한 다음 (key, value) 쌍 리스트로 평탄화하여 DNA 시퀀스당 최대 6개의 (key, value) 쌍만 내보냅니다.
- (key, value) 쌍 수가 줄어들어 네트워크 트래픽 요구가 낮아집니다.
- `reduceByKey()`를 사용하여 모든 (key, value) 쌍을 줄이므로 확장성 문제가 없습니다.

**단점:**
- DNA 문자열당 최대 6개의 (key, value) 쌍을 여전히 내보내므로 성능이 최적이 아닙니다.
- 대규모 데이터셋이나 제한된 리소스로 DNA 시퀀스당 딕셔너리 생성으로 인해 여전히 너무 많은 메모리를 사용할 수 있습니다.

---

## DNA 염기 카운트 솔루션 3

이 최종 솔루션은 버전 1과 2를 개선한 것으로 확장성 문제가 전혀 없는 최적의 솔루션입니다. 여기서는 `mapPartitions()`라는 강력하고 효율적인 Spark 변환을 사용하여 DNA 염기 카운트 문제를 해결합니다.

### mapPartitions() 변환

소스 RDD가 RDD[T]이고 대상 RDD가 RDD[U]인 경우:

```python
pyspark.RDD.mapPartitions(f, preservesPartitioning=False)

설명:
    소스 RDD의 각 파티션에 함수 f()를 적용하여
    새 RDD(대상 RDD라고 함)를 반환합니다.
    
    f()의 입력은 소스 RDD의 단일 파티션을
    나타내는 반복자(타입 T)입니다.
    함수 f()는 타입 U의 객체를 반환합니다.
    
    f: Iterator<T> --> U
    
    mapPartitions: RDD[T]--f()--> RDD[U]
```

`mapPartitions()` 변환의 의미를 이해하려면 먼저 Spark에서 파티션과 파티셔닝의 개념을 이해해야 합니다. 비공식적으로 Spark 용어를 사용하면, 입력 데이터(이 경우 FASTA 형식의 DNA 시퀀스)는 RDD로 표현됩니다. Spark는 RDD를 자동으로 파티셔닝하고 파티션을 노드에 분산합니다.

예를 들어, 60억 개의 레코드가 있고 Spark 파티셔너가 입력 데이터를 3,000개의 청크/파티션으로 파티셔닝한다고 가정합니다. 각 파티션은 대략 200만 개의 레코드를 가지며 단일 `mapPartitions()` 변환에 의해 처리됩니다.

솔루션 3에서는 DNA 문자와 관련 빈도를 집계하기 위해 **FASTA 레코드당 딕셔너리가 아닌 파티션당 딕셔너리 하나를 생성**합니다. 이것은 솔루션 1과 2에 비해 엄청난 개선입니다. 클러스터에서 3,000개의 해시 테이블을 생성하는 것은 입력 레코드당 딕셔너리를 생성하는 것에 비해 매우 적은 메모리를 사용합니다. 이 솔루션은 클러스터에서 모든 파티션의 동시적이고 독립적인 처리로 인해 높은 확장성과 빠른 속도를 제공합니다.

> **map() 대 mapPartitions()**
>
> Spark의 `map()`과 `mapPartitions()` 변환의 주요 차이점은 무엇입니까? 간단히 말해서 `map()`은 1대1 변환입니다: 소스 RDD의 각 요소를 대상 RDD의 단일 요소로 매핑합니다. 반면에 `mapPartitions()`는 다대1 변환으로 간주할 수 있습니다: 소스 RDD의 각 파티션(수천 또는 수백만 개의 요소로 구성)을 대상 RDD의 단일 요소로 매핑합니다.
>
> `map()` 변환은 매퍼 함수를 적용하여 소스 RDD의 각 요소를 대상 RDD의 단일 요소로 변환합니다. `mapPartitions(func)`는 각 파티션에 `func()`를 적용하여 소스 RDD의 각 파티션을 대상 RDD의 여러 요소(또는 없음)로 변환합니다. `mapPartitions()` 변환은 파티션에 대한 맵 연산이지 파티션 요소에 대한 연산이 아닙니다. 이 변환은 `map()` 및 `foreach()`와 달리 입력 RDD 파티션당 한 번 호출됩니다. 주요 장점은 요소별 기준(map() 및 foreach()에서 수행됨)이 아닌 파티션별 기준으로 초기화를 수행할 수 있다는 것입니다.

*그림 2-4. mapPartitions() 변환*

그림 2-4 설명:

- 소스 RDD는 모든 입력을 RDD[String]으로 나타냅니다. FASTA 파일의 각 레코드는 String 객체입니다.
- 전체 입력은 N개의 청크 또는 파티션으로 파티셔닝됩니다(N은 데이터 크기와 클러스터 리소스에 따라 100, 200, 1000, ...일 수 있음). 각 파티션은 수천 또는 수백만 개의 DNA 시퀀스를 보유할 수 있습니다.
- 각 파티션은 제공된 `func()`에 의해 처리되도록 `mapPartitions()` 매퍼/워커/실행기로 전송됩니다. `func()`는 파티션(String 타입의 반복자)을 받아들이고 최대 6개의 (key, value) 쌍을 반환합니다. 파티션은 병렬로 독립적으로 처리됩니다.
- 모든 파티션 처리가 완료되면 결과가 대상 RDD에 병합됩니다. 이는 키가 DNA 문자이고 값이 해당 DNA 문자의 빈도인 RDD[(String, Integer)]입니다.

*그림 2-5. mapPartitions()를 사용하여 DNA 염기 카운트 문제 해결*

입력이 총 50억 개의 레코드를 가지고 N = 50,000이면 각 파티션은 약 100,000개의 FASTA 레코드를 가집니다(50억 = 50,000 × 100,000). 따라서 각 `func()`는 약 100,000개의 FASTA 레코드를 처리(반복)합니다. 각 파티션은 최대 6개의 (key, value) 쌍을 내보냅니다. 키는 {"a", "t", "c", "g", "n", "z"}에 있습니다.

```python
source: RDD[T]

# 매개변수 p: iterator<T>
def func(p):
    u = <p로 표시되는 단일 파티션의 모든 요소를 반복하여
         타입 U의 객체 생성>
    return u
#end-def

target = source.mapPartitions(func)

target: RDD[U]
```

일반 템플릿으로 Python에서 `func()` 정의:

```python
# 매개변수: iterator, 단일 파티션을 나타냄
#
# iterator는 mapPartitions() 변환의 매개변수로,
# 단일 파티션의 모든 요소를 반복할 수 있습니다.
#
# source는 RDD[T]
# target은 RDD[U]

def func(iterator):
    # 1. iterator가 비어 있지 않은지 확인합니다.
    #    비어 있으면 적절히 처리합니다.
    
    # 2. 원하는 데이터 구조
    #    (딕셔너리 및 리스트 등)를 초기화합니다.
    
    # 3. 주어진 파티션의 모든 레코드를 반복합니다.
    for record in iterator:
        # 3.1 레코드 처리
        # 3.2 데이터 구조 업데이트
    #end-for
    
    # 4. 필요한 경우 데이터 구조(DS)를 후처리합니다.
    result_for_single_partition = post_process(DS)
    
    # 5. result_for_single_partition을 반환합니다.
#end-def
```

> **요약 디자인 패턴**
>
> Spark의 `mapPartitions()` 변환은 요약 디자인 패턴을 구현하는 데 사용할 수 있습니다. 이는 빅데이터로 작업하고 지역화된 레코드 집합만 보아서는 얻을 수 없는 통찰력을 얻을 수 있도록 요약 보기를 얻고자 할 때 유용합니다.

`mapPartitions()` 변환은 언제 사용해야 합니까?

- 각 파티션에서 압축되거나 최소한의 정보를 추출하려고 할 때 특히 유용합니다
- 입력에서 최소값과 최대값을 찾거나 상위 10개(또는 하위 10개) 값을 찾으려고 할 때
- 파티션당 상위(또는 하위) 10개를 찾은 다음 모든 파티션의 상위(또는 하위) 10개를 찾습니다
- 이렇게 하면 너무 많은 중간 (key, value) 쌍을 내보내는 것을 피할 수 있습니다

데이터베이스 연결과 같은 무거운 초기화를 수행해야 할 때도 유용합니다:

```python
# source_rdd: RDD[T]
# target_rdd: RDD[U]
target_rdd = source_rdd.mapPartitions(func)

def func(partition):
    # 파티션당 무거운 연결 객체 생성
    connection = <파티션당 db 연결 생성>
    
    data_structures = <데이터 구조 생성 및 초기화>
    
    # 모든 파티션 요소 반복
    for rdd_element in partition:
        # connection과 rdd_element를 사용하여
        # 데이터베이스에 쿼리 실행
        # data_structures 업데이트
    #end-for
    
    connection.close()  # 여기서 db 연결 닫기
    
    u = <data_structures에서 타입 U 객체 준비>
    return u
#end-def
```

*그림 2-6. DNA 염기 카운트 솔루션 3*

중요 사항:
- 그림에서는 파티션당 4개의 레코드(2개의 FASTA 시퀀스)만 보여주지만 실제로는 각 파티션에 수천 또는 수백만 개의 레코드가 포함될 수 있습니다
- Spark 클러스터에 충분한 리소스가 있으면 각 파티션을 병렬로 독립적으로 처리할 수 있습니다
- 일반적으로 데이터가 많지만 해당 데이터에서 적은 양의 정보만 추출해야 하는 경우 `mapPartitions()`가 좋은 선택이며 `map()` 및 `flatMap()` 변환보다 성능이 우수합니다

### 단계 1: 입력에서 RDD[String] 생성

```python
input_path = ".../code/chap02/sample.fasta"
>>> records = spark.sparkContext.textFile(input_path)
```

### 단계 2: 파티션을 처리하는 함수 정의

파티션 수 제어:
```python
>>> numbers = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
>>> numOfPartitions = 3
>>> rdd = sc.parallelize(numbers, numOfPartitions)

>>> rdd.collect()
[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]

>>> rdd.getNumPartitions()
3
```

파티션 확인을 위한 `scan()` 함수:
```python
>>> def scan(iterator):
...     print(list(iterator))
>>> #end-def
>>> rdd.foreachPartition(scan)
1 2 3
===
7 8 9 10
===
4 5 6
===
```

`adder()` 함수 정의 및 적용:
```python
>>> def adder(iterator):
...     yield sum(iterator)
...
>>> rdd.mapPartitions(adder).collect()
[6, 34, 15]
```

DNA 염기 카운팅을 위한 `process_FASTA_partition()` 함수:

```python
#-------------------------------------
# 매개변수: iterator
# 소스 RDD의 단일 파티션을 나타내는 iterator를 받아
# 파티션의 모든 요소를 반복하여 처리합니다.
#
# 이 함수는 DNA 문자의 해시 맵(딕셔너리)을 생성한 다음
# (key, value) 쌍으로 평탄화합니다.
#--------------------------------------
from collections import defaultdict

def process_FASTA_partition(iterator):
    hashmap = defaultdict(int)
    
    for fasta_record in iterator:
        if (fasta_record.startswith(">")):
            hashmap["z"] += 1
        else:
            chars = fasta_record.lower()
            for c in chars:
                hashmap[c] += 1
    #end-for
    
    print("hashmap=", hashmap)
    key_value_list = [(k, v) for k, v in hashmap.items()]
    print("key_value_list=", key_value_list)
    return key_value_list
```

- 입력 매개변수 iterator는 단일 파티션에 대한 핸들/포인터입니다
- [String, Integer] 해시 테이블을 생성합니다
- 입력 데이터의 주석을 처리합니다
- DNA 시퀀스를 처리합니다
- 해시 테이블을 채웁니다
- 해시 테이블을 (dna_letter, frequency) 쌍 리스트로 평탄화합니다
- (dna_letter, frequency) 쌍 리스트를 반환합니다

`defaultdict(int)`를 사용하면 존재하지 않는 키에 대한 기본값으로 0을 제공합니다.

### 단계 3: 각 파티션에 커스텀 함수 적용

```python
>>> records_rdd.getNumPartitions()
2
>>> pairs_rdd = records_rdd.mapPartitions(process_FASTA_partition)

>>> # 파티션 1의 출력
hashmap= defaultdict(<type 'int'>,
{
  'a': 38, 'c': 28, 'g': 28,
  'n': 2, 't': 24, 'z': 3
})
key_value_list= [
   ('a', 38), ('c', 28), ('g', 28),
   ('n', 2), ('t', 24), ('z', 3)]

>>> # 파티션 2의 출력
hashmap= defaultdict(<type 'int'>,
{
  'a': 35, 'c': 33,
  't': 21, 'g': 25, 'z': 1,
})
key_value_list= [
  ('a', 35), ('c', 33),
  ('t', 21), ('g', 25), ('z', 1),
]
```

이 솔루션에서 각 파티션은 최대 6개의 (key, value) 쌍을 반환합니다:
```
('a', count-of-a)
('t', count-of-t)
('c', count-of-c)
('g', count-of-g)
('n', count-of-non-atcg)
('z', count-of-DNA-sequences)
```

모든 파티션의 최종 컬렉션:
```python
>>> pairs_rdd.collect()
[
  ('a', 38), ('c', 28), ('t', 24), ('z', 3),
  ('g', 28), ('n', 2), ('a', 35), ('c', 33),
  ('t', 21), ('g', 25), ('z', 1)
]
```

모든 파티션의 출력 집계 및 합산:
```python
>>> frequencies_rdd = pairs_rdd.reduceByKey(lambda a, b: a+b)
>>> frequencies_rdd.collect()
[
  ('a', 73),
  ('c', 61),
  ('g', 53),
  ('t', 45),
  ('n', 2),
  ('z', 4),
]
```

### 솔루션 3의 장단점

**장점:**
- DNA 염기 카운트 문제에 대한 최적의 솔루션입니다. 제공된 솔루션이 작동하며 간단하고 효율적입니다. 레코드당이 아닌 파티션당 딕셔너리를 생성하여 솔루션 1과 2보다 적은 수의 (key, value) 쌍을 내보냅니다.
- 각 파티션을 처리하기 위해 `mapPartitions()`를 사용하고 파티션에서 내보낸 모든 (key, value) 쌍을 줄이기 위해 `reduceByKey()`를 사용하므로 확장성 문제가 없습니다.
- 최대 N개의 딕셔너리만 생성됩니다. 여기서 N은 모든 입력 데이터의 총 파티션 수입니다(수백 또는 수천 개일 수 있음). 이것은 확장성에 위협이 되지 않으며 너무 많은 메모리를 사용하지 않습니다.

**단점:**
- 이 솔루션에는 사용자 정의 코드가 필요합니다.

---

## 요약 (Summary)

요약하면:

- 다양한 액션과 변환을 사용하여 빅데이터 문제를 해결하는 방법은 일반적으로 여러 가지가 있습니다. 모두 동일한 결과를 달성하지만 성능은 다를 수 있습니다. 특정 데이터 문제를 해결하기 위해 변환을 선택할 때 토이 데이터가 아닌 "실제" 빅데이터로 테스트해야 합니다.

- 대량의 (key, value) 쌍의 경우 전반적으로 `reduceByKey()` 변환은 다른 셔플링 알고리즘으로 인해 `groupByKey()`보다 성능이 좋습니다.

- 빅데이터가 있고 작은 양의 정보를 추출하고 집계하거나 파생하려는 경우(예: 최소값과 최대값 또는 상위 10개 값 찾기, DNA 염기 카운트 문제에서처럼 값 계산) `mapPartitions()` 변환이 종종 좋은 선택입니다.

- 더 적은 (key, value) 쌍을 내보내면 데이터 솔루션의 성능이 향상됩니다. 이렇게 하면 Spark 애플리케이션의 정렬 및 셔플 단계에 필요한 시간이 줄어듭니다.

다음으로 매퍼 변환에 대해 더 자세히 알아보겠습니다.
