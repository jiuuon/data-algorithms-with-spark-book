# Chapter 1: Spark와 PySpark 소개

Spark는 대규모 데이터 처리를 위한 강력한 분석 엔진으로, 빅데이터 애플리케이션의 속도, 사용 편의성, 확장성을 목표로 합니다. 이는 매일 빅데이터를 다루는 많은 기업들이 사용하는 검증되고 널리 채택된 기술입니다. Spark의 "네이티브" 언어는 Scala(대부분의 Spark는 Scala로 개발됨)이지만, Java, Python, R에서도 고수준 API를 제공합니다.

이 책에서는 Spark 프로그래밍 모델을 Python에 노출시키는 API인 PySpark를 통해 Python을 사용할 것입니다. Python이 가장 접근하기 쉬운 프로그래밍 언어이고 Spark의 강력하고 표현력 있는 API와 함께, PySpark의 단순함은 우리에게 최선의 선택입니다. PySpark는 Python 프로그래밍 언어에서 Spark를 위한 인터페이스로, 다음 두 가지 중요한 기능을 제공합니다:

- Python API를 사용하여 Spark 애플리케이션을 작성할 수 있습니다.
- 분산 환경에서 데이터를 대화형으로 분석하기 위한 PySpark 셸을 제공합니다.

이 장의 목적은 PySpark를 Spark 생태계의 주요 구성 요소로 소개하고 ETL 작업, 수십억 개의 문서 색인화, 수백만 개의 게놈 수집, 머신 러닝, 그래프 데이터 분석, DNA 데이터 분석 등과 같은 빅데이터 작업에 효과적으로 사용할 수 있음을 보여주는 것입니다. Spark와 PySpark 아키텍처를 검토하고 PySpark의 표현력 있는 강력함을 보여주는 예제를 제공하겠습니다. Spark의 핵심 기능(변환 및 액션)과 개념에 대한 개요를 제시하여 바로 Spark와 PySpark를 사용할 수 있도록 할 것입니다.

Spark의 주요 데이터 추상화는 RDD(Resilient Distributed Dataset), DataFrame, Dataset입니다. 보시다시피, 데이터(Hadoop 파일, Amazon S3 객체, Linux 파일, 컬렉션 데이터 구조, 관계형 데이터베이스 테이블 등으로 저장됨)를 RDD와 DataFrame의 모든 조합으로 표현할 수 있습니다.

데이터가 Spark 데이터 추상화로 표현되면, 원하는 최종 형태가 될 때까지 데이터에 변환을 적용하고 새로운 데이터 추상화를 만들 수 있습니다. Spark의 변환(`map()` 및 `reduceByKey()` 등)을 사용하여 원하는 결과를 얻을 때까지 데이터를 한 형태에서 다른 형태로 변환할 수 있습니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

## 왜 데이터 분석에 Spark를 사용하는가

Spark는 대규모 데이터 처리에 사용할 수 있는 강력한 분석 엔진입니다. Spark를 사용하는 가장 중요한 이유는:

- Spark는 단순하고, 강력하며, 빠릅니다.
- Spark는 무료이며 오픈 소스입니다.
- Spark는 어디서나 실행됩니다(Hadoop, Mesos, Kubernetes, 독립형 또는 클라우드).
- Spark는 모든 데이터 소스에서 데이터를 읽고 쓸 수 있습니다(Amazon S3, Hadoop HDFS, 관계형 데이터베이스 등).
- Spark는 거의 모든 데이터 애플리케이션과 통합될 수 있습니다.
- Spark는 행 기반(Avro 등) 및 열 기반(Parquet, ORC 등) 형식으로 데이터를 읽고 쓸 수 있습니다.
- Spark는 모든 종류의 ETL 프로세스를 위한 풍부하지만 단순한 API 세트를 가지고 있습니다.

지난 5년간 Spark는 모든 빅데이터 문제를 해결하는 데 사용할 수 있을 정도로 발전했습니다. 이는 Facebook, Illumina, IBM, Google과 같은 모든 빅데이터 기업들이 매일 프로덕션 시스템에서 Spark를 사용한다는 사실로 뒷받침됩니다.

Spark는 대규모 데이터 처리와 MapReduce 문제 및 그 이상을 해결하기 위한 최고의 선택 중 하나입니다. 강력한 API와 속도로 빅데이터의 힘을 활용할 수 있기 때문입니다. MapReduce/Hadoop을 사용하여 빅데이터 문제를 해결하는 것은 복잡하며, 기본적인 문제를 해결하기 위해서도 많은 저수준 코드를 작성해야 합니다—바로 여기서 Spark의 강력함과 단순함이 빛을 발합니다.

Apache Spark는 인메모리 캐싱과 빠른 성능을 위한 최적화된 실행을 사용하기 때문에 Apache Hadoop보다 상당히 빠르며, 일반 배치 처리, 스트리밍 분석, 머신 러닝, 그래프 알고리즘, SQL 쿼리를 지원합니다.

PySpark에서 Spark는 두 가지 기본적인 데이터 추상화를 가지고 있습니다: RDD와 DataFrame. 데이터를 읽고 RDD(동일한 타입의 요소 집합) 또는 DataFrame(명명된 열이 있는 행의 테이블)으로 표현하는 방법을 가르쳐 드리겠습니다. 이를 통해 분산된 데이터 컬렉션에 구조를 부여하여 더 높은 수준의 추상화를 허용합니다. 데이터가 RDD 또는 DataFrame으로 표현되면, 데이터를 원하는 형태로 변환하기 위해 변환 함수(매퍼, 필터, 리듀서 등)를 적용할 수 있습니다.

### 간단한 RDD 변환 예제

Figure 1-1에서 간단한 RDD 변환이 표현되어 있습니다. 이 그림은 다음 변환을 보여줍니다:

1. 먼저 SparkSession 인스턴스를 사용하여 입력 데이터(sample.txt라는 텍스트 파일로 표현됨)를 읽습니다. SparkSession은 Spark 프로그래밍의 진입점입니다. 입력을 읽으면 새 RDD가 `RDD[String]`으로 생성됩니다:

```python
# SparkSession 인스턴스 생성
spark = SparkSession.builder.getOrCreate()
# 모든 입력 레코드를 나타내는 RDD[String] 생성
# 각 레코드는 RDD 요소가 됨
records = spark.sparkContext.textFile("sample.txt")
```

2. 다음으로, 모든 문자를 소문자로 변환합니다. 이는 1대1 변환인 `map()` 변환으로 수행됩니다:

```python
# RDD의 각 요소를 소문자로 변환
# x는 RDD의 단일 요소를 나타냄
# records: 소스 RDD[String]
# records_lowercase: 대상 RDD[String]
records_lowercase = records.map(lambda x: x.lower())
```

3. 그런 다음, 1대다 변환인 `flatMap()` 변환을 사용하여 각 요소(단일 레코드를 나타냄)를 대상 요소의 시퀀스(각각 단어를 나타냄)로 변환합니다:

```python
# 각 레코드를 단어 리스트로 분할
# records_lowercase: 소스 RDD[String]
# words: 대상 RDD[String]
words = records_lowercase.flatMap(lambda x: x.split(","))
```

4. 마지막으로, 길이가 2 이하인 단어 요소를 삭제합니다. 다음 `filter()` 변환은 원하지 않는 단어를 삭제하고 길이가 2보다 큰 단어만 유지합니다:

```python
# 길이가 2보다 큰 단어만 유지
# x는 단어를 나타냄
# words: 소스 RDD[String]
# filtered: 대상 RDD[String]
filtered = words.filter(lambda x: len(x) > 2)
```

보시다시피, Spark 변환은 고수준이며 강력하고 간단합니다. Spark는 본질적으로 분산되고 병렬적입니다: 입력 데이터가 파티셔닝되어 클러스터 환경에서 변환(매퍼, 필터, 리듀서 등)에 의해 병렬로 처리될 수 있습니다.

요약하면, PySpark에서 데이터 분석 문제를 해결하려면 데이터를 읽고 RDD 또는 DataFrame으로 표현한 다음(데이터 형식의 특성에 따라), 데이터를 원하는 출력으로 변환하기 위한 일련의 변환을 작성합니다. Spark는 자동으로 DataFrame과 RDD를 파티셔닝하고 파티션을 다른 클러스터 노드에 분산합니다.

파티션은 Spark에서 병렬 처리의 기본 단위입니다. 병렬성은 개발자가 클러스터의 수백 대의 컴퓨터 서버에서 작업을 병렬로 독립적으로 수행할 수 있게 합니다. Spark의 파티션은 클러스터의 노드에 저장된 데이터의 청크(논리적 분할)입니다. DataFrame과 RDD는 파티션의 컬렉션입니다. Spark는 RDD와 DataFrame에 대한 기본 데이터 파티셔너를 가지고 있지만, 자체 사용자 정의 프로그래밍으로 해당 파티셔닝을 재정의할 수 있습니다.

## Spark 생태계

Spark의 생태계는 세 가지 주요 구성 요소를 가지고 있습니다:

**환경 (Environments)**
Spark는 어디서나 실행할 수 있으며 다른 환경과 잘 통합됩니다.

**애플리케이션 (Applications)**
Spark는 다양한 빅데이터 플랫폼 및 애플리케이션과 잘 통합됩니다.

**데이터 소스 (Data sources)**
Spark는 많은 데이터 소스에서 데이터를 읽고 쓸 수 있습니다.

Spark의 광대한 생태계는 PySpark를 ETL, 데이터 분석 및 기타 많은 작업을 위한 훌륭한 도구로 만듭니다. PySpark를 사용하면 다양한 데이터 소스(Linux 파일 시스템, Amazon S3, Hadoop Distributed File System, 관계형 테이블, MongoDB, Elasticsearch, Parquet 파일 등)에서 데이터를 읽고 RDD나 DataFrame과 같은 Spark 데이터 추상화로 표현할 수 있습니다.

## Spark 아키텍처

작은 데이터가 있을 때는 단일 컴퓨터로 합리적인 시간 내에 분석할 수 있습니다. 대용량 데이터가 있을 때, 단일 컴퓨터를 사용하여 해당 데이터를 분석하고 처리하는 것(그리고 저장하는 것)은 극도로 느리거나 불가능할 수 있습니다. 이것이 바로 Spark를 사용하려는 이유입니다.

Spark는 코어 라이브러리와 내장 라이브러리 세트(SQL, GraphX, Streaming, MLlib)를 가지고 있습니다. DataSource API를 통해 Spark는 Hadoop, HBase, Amazon S3, Elasticsearch, MySQL 등 많은 데이터 소스와 상호작용할 수 있습니다.

### 핵심 용어

Spark의 아키텍처를 이해하려면 몇 가지 핵심 용어를 이해해야 합니다:

**SparkSession**
`pyspark.sql` 패키지에 정의된 `SparkSession` 클래스는 Dataset 및 DataFrame API로 Spark 프로그래밍을 위한 진입점입니다. Spark 클러스터로 유용한 작업을 수행하려면 먼저 이 클래스의 인스턴스를 생성해야 하며, 이를 통해 SparkContext 인스턴스에 액세스할 수 있습니다.

> **참고**: PySpark는 Spark API에 액세스하기 위한 포괄적인 API(패키지, 모듈, 클래스, 메서드로 구성됨)를 가지고 있습니다. 이 책에서 논의되는 모든 Spark API, 패키지, 모듈, 클래스, 메서드는 PySpark 전용입니다. 예를 들어, SparkContext 클래스를 참조할 때는 pyspark 패키지에 정의된 `pyspark.SparkContext` Python 클래스를 참조하고, SparkSession 클래스를 참조할 때는 pyspark.sql 모듈에 정의된 `pyspark.sql.SparkSession` Python 클래스를 참조합니다.

**SparkContext**
`pyspark` 패키지에 정의된 `SparkContext` 클래스는 Spark 기능의 주요 진입점입니다. SparkContext는 Spark 클러스터 관리자에 대한 연결을 보유하며 클러스터에서 RDD와 브로드캐스트 변수를 생성하는 데 사용할 수 있습니다. SparkSession 인스턴스를 생성하면 SparkContext는 속성 `SparkSession.sparkContext`로 세션 내에서 사용할 수 있게 됩니다.

**Driver**
모든 Spark 애플리케이션(PySpark 셸 및 독립형 Python 프로그램 포함)은 독립적인 프로세스 집합으로 실행됩니다. 이러한 프로세스는 드라이버 프로그램의 SparkContext에 의해 조정됩니다. Spark에 독립형 Python 프로그램을 제출하려면 PySpark API(또는 Java 또는 Scala)로 드라이버 프로그램을 작성해야 합니다. 이 프로그램은 애플리케이션의 `main()` 함수를 실행하고 SparkContext를 생성하는 프로세스를 담당합니다. RDD와 DataFrame을 생성하는 데도 사용할 수 있습니다.

**Worker**
Spark 클러스터 환경에서는 두 가지 유형의 노드가 있습니다: 하나(또는 고가용성을 위해 두 개)의 마스터와 워커 집합. 워커는 클러스터에서 프로그램을 실행할 수 있는 모든 노드입니다. 애플리케이션에 대해 프로세스가 시작되면, 이 애플리케이션은 워커 노드에서 실행기(executor)를 획득하며, 이는 Spark 작업을 실행하는 역할을 합니다.

**Cluster Manager**
"마스터" 노드는 클러스터 관리자로 알려져 있습니다. 이 노드의 주요 기능은 클러스터 환경과 Spark가 작업을 실행하기 위해 활용할 서버를 관리하는 것입니다. 클러스터 관리자는 각 애플리케이션에 리소스를 할당합니다. Spark는 실행 위치에 따라 다섯 가지 유형의 클러스터 관리자를 지원합니다:

1. Standalone (Spark 자체 내장 클러스터 환경)
2. Mesos (분산 시스템 커널)
3. Hadoop YARN
4. Kubernetes
5. Amazon EC2

### Spark 아키텍처 요약

Spark 아키텍처의 고수준 뷰를 살펴보면, 비공식적으로 Spark 클러스터는 마스터 노드("클러스터 관리자")와 워커(실행기) 노드 집합으로 구성됩니다. 마스터 노드는 Spark 애플리케이션을 관리하는 역할을 하고, 워커 노드는 Spark 애플리케이션(클러스터에서 실행하려는 애플리케이션)이 제출한 작업을 실행하는 역할을 합니다.

Spark가 실행되는 환경에 따라 이 서버 클러스터를 관리하는 클러스터 관리자는 Spark의 독립형 클러스터 관리자, Kubernetes, Hadoop YARN 또는 Mesos가 됩니다. Spark 클러스터가 실행 중일 때, Spark 애플리케이션을 클러스터 관리자에 제출할 수 있으며, 클러스터 관리자는 데이터 분석을 완료할 수 있도록 애플리케이션에 리소스를 부여합니다.

클러스터는 비즈니스 요구 사항과 프로젝트 요구 사항에 따라 하나, 수십, 수백 또는 수천 개의 워커 노드를 가질 수 있습니다. MacBook, Linux 또는 Windows PC와 같은 독립형 서버에서 Spark를 실행할 수 있지만, 일반적으로 프로덕션 환경에서는 Linux 서버 클러스터에서 Spark를 실행합니다.

PySpark 셸을 시작하면(`<spark-installed-dir>/bin/pyspark` 실행), 자동으로 두 개의 변수/객체가 정의됩니다:

**spark**
DataFrame을 생성하는 데 이상적인 SparkSession 인스턴스

**sc**
RDD를 생성하는 데 이상적인 SparkContext 인스턴스

자체 포함된 PySpark 애플리케이션(PySpark API를 사용하는 Python 드라이버)을 작성하는 경우, SparkSession 인스턴스를 직접 명시적으로 생성해야 합니다. SparkSession은 다음에 사용할 수 있습니다:

- DataFrame 생성
- DataFrame을 테이블로 등록
- 테이블에 대한 SQL 실행 및 테이블 캐싱
- 텍스트, CSV, JSON, Parquet 및 기타 파일 형식 읽기/쓰기
- 관계형 데이터베이스 테이블 읽기/쓰기

SparkSession을 Python에서 생성하려면 다음과 같은 빌더 패턴을 사용합니다:

```python
# 필요한 Spark 클래스 임포트
from pyspark.sql import SparkSession

# SparkSession 인스턴스를 spark로 생성
spark = SparkSession.builder \
  .master("local") \
  .appName("my-application-name") \
  .config("spark.some.config.option", "some-value") \
  .getOrCreate()

# SparkSession 디버그
print(spark.version)

# SparkContext에 대한 참조를 sc로 생성
# SparkContext는 새 RDD를 생성하는 데 사용됨
sc = spark.sparkContext

# SparkContext 디버그
print(sc)
```

코드 설명:
- `pyspark.sql` 모듈에서 SparkSession 클래스를 임포트합니다.
- SparkSession 인스턴스를 구성하는 데 사용되는 Builder API에 대한 액세스를 제공합니다.
- config 옵션을 설정합니다. 이 메서드를 사용하여 설정된 옵션은 SparkConf와 SparkSession 자체 구성에 모두 자동으로 전파됩니다.
- 기존 SparkSession을 가져오거나, 없으면 여기에 설정된 옵션을 기반으로 새 SparkSession을 생성합니다.

SparkContext는 Spark 기능의 주요 진입점입니다. 셸(PySpark 셸 등) 또는 PySpark 드라이버 프로그램은 두 개 이상의 SparkContext 인스턴스를 생성할 수 없습니다. SparkContext는 Spark 클러스터에 대한 연결을 나타내며, 해당 클러스터에서 새 RDD와 브로드캐스트 변수(공유 데이터 구조 및 컬렉션—읽기 전용 전역 변수의 일종)를 생성하는 데 사용할 수 있습니다.

SparkSession과 SparkContext 객체를 생성하려면 다음 패턴을 사용합니다:

```python
# SparkSession 인스턴스 생성
spark_session = SparkSession.builder.getOrCreate()

# SparkSession을 사용하여 SparkContext에 액세스
spark_context = spark_session.sparkContext
```

RDD만 사용할 경우 다음과 같이 SparkContext 인스턴스를 생성할 수 있습니다:

```python
from pyspark import SparkContext
spark_context = SparkContext("local", "myapp")
```

> **Spark 사용 사례**
> 대기업들이 Spark를 어떻게 사용하는지에 대한 몇 가지 예:
> - Facebook은 매일 60TB의 데이터를 처리합니다. Spark와 MapReduce는 프로덕션 데이터를 처리하는 데 사용되는 알고리즘의 핵심입니다.
> - Viacom은 약 160개국에 170개의 케이블, 방송 및 온라인 네트워크를 보유하고 있으며, 시청자 충성도와 수익을 높이기 위해 페타바이트의 네트워크 데이터를 수집하고 분석하는 데이터 기반 기업으로 변모하고 있습니다.
> - Illumina는 Spark, PySpark, MapReduce 및 분산 알고리즘을 사용하여 수천 개의 게놈(단일 서버에 맞거나 처리할 수 없는 빅데이터)을 수집합니다.
> - IBM은 매일 Spark, MapReduce 및 분산 알고리즘을 사용하여 계산과 작업을 확장합니다.

## PySpark의 강력함

PySpark는 Apache Spark를 위한 Python API로, Spark와 Python 프로그래밍 언어 간의 협업을 지원하도록 설계되었습니다. 대부분의 데이터 과학자들은 이미 Python을 알고 있으며, PySpark는 Spark를 사용한 분산 컴퓨팅을 위한 짧고 간결한 코드를 쉽게 작성할 수 있게 해줍니다. 요약하면, RDD, DataFrame, GraphFrames, MLlib, SQL 등을 지원하여 복잡한 데이터 요구 사항을 처리할 수 있는 올인원 생태계입니다.

간단한 예제로 PySpark의 놀라운 힘을 보여드리겠습니다. 검색 엔진이 많은 웹 서버에서 수집한 사용자별 URL 방문 데이터가 많이 포함된 레코드가 있다고 가정해 봅시다. 형식은 다음과 같습니다:

```
<url_address><,><frequency>
```

예시 레코드:
```
http://mapreduce4hackers.com,19779
http://mapreduce4hackers.com,31230
http://mapreduce4hackers.com,15708
...
https://www.illumina.com,87000
https://www.illumina.com,58086
...
```

키(url_address)별 방문 횟수의 평균, 중앙값, 표준 편차를 구하고 싶다고 가정해 봅시다. 또한 길이가 5 미만인 레코드(잘못된 URL일 수 있음)를 삭제하려고 합니다.

먼저, 문제를 해결하는 데 도움이 되는 기본 Python 함수를 만들어 봅시다. 첫 번째 함수 `create_pair()`는 `<url_address><,><frequency>` 형식의 단일 레코드를 받아 (key, value) 쌍을 반환합니다:

```python
# (url_address, frequency) 쌍 생성
# url_address가 키이고 frequency가 값
# record는 RDD[String]의 단일 요소를 나타냄
# record: <url_address><,><frequency>
def create_pair(record):
    tokens = record.split(',')
    url_address = tokens[0]
    frequency = tokens[1]
    return (url_address, frequency)
#end-def
```

다음 함수 `compute_stats()`는 주파수 목록(숫자)을 받아 평균, 중앙값, 표준 편차 세 값을 계산합니다:

```python
# 주어진 숫자 집합에 대해 평균, 중앙값, 표준 편차 계산
import statistics
# frequencies = [number1, number2, ...]
def compute_stats(frequencies):
    average = statistics.mean(frequencies)
    median = statistics.median(frequencies)
    standard_deviation = statistics.stdev(frequencies)
    return (average, median, standard_deviation)
#end-def
```

이제 Spark 변환과 사용자 정의 Python 함수를 사용하여 단 몇 줄의 코드로 PySpark의 놀라운 힘을 보여드리겠습니다:

```python
# input_path = "s3://<bucket>/key"
input_path = "/tmp/myinput.txt"
results = spark \
        .sparkContext \
        .textFile(input_path) \
        .filter(lambda record: len(record) > 5) \
        .map(create_pair) \
        .groupByKey() \
        .mapValues(compute_stats)
```

코드 설명:
- `spark`는 SparkSession 인스턴스를 나타내며, Spark 프로그래밍의 진입점입니다.
- `sparkContext`(SparkSession의 속성)는 Spark 기능의 주요 진입점입니다.
- 데이터를 분산된 String 레코드 집합으로 읽습니다(`RDD[String]` 생성).
- 길이가 5 이하인 레코드를 삭제합니다(길이가 5보다 큰 레코드만 유지).
- 입력 레코드에서 (url_address, frequency) 쌍을 생성합니다.
- 키별로 데이터를 그룹화합니다—각 키(url_address)는 빈도 목록과 연결됩니다.
- 빈도 목록에 `compute_stats()` 함수를 적용합니다.

결과는 다음 형태의 (key, value) 쌍 집합이 됩니다:
```
(url_address, (average, median, standard_deviation))
```

> **중요**: Spark에서 가장 중요한 것은 데이터를 파티셔닝하여 함수와 작업의 동시성을 최대화한다는 것입니다.
>
> 예를 들어, 입력 데이터가 6,000억 행이고 10개 노드의 클러스터를 사용한다면, 입력 데이터는 N개(N > 1)의 청크로 파티셔닝되어 독립적으로 병렬 처리됩니다. N=20,000(청크 또는 파티션 수)이면, 각 청크는 약 3,000만 개의 레코드/요소를 갖게 됩니다(600,000,000,000 / 20,000 = 30,000,000). 큰 클러스터가 있다면 20,000개의 모든 청크가 한 번에 처리될 수 있습니다. 작은 클러스터라면 100개의 청크만 독립적으로 병렬 처리될 수 있습니다. 이 프로세스는 20,000개의 모든 청크가 처리될 때까지 계속됩니다.

## PySpark 아키텍처

PySpark는 Spark의 Java API 위에 구축되었습니다. 데이터는 Python에서 처리되고 Java Virtual Machine(JVM)에서 캐시/셔플됩니다(셔플 개념은 Chapter 2에서 다룹니다).

Python 드라이버 프로그램(Python으로 작성된 Spark 애플리케이션)에서 SparkContext는 Py4J를 사용하여 JVM을 시작하고 JavaSparkContext를 생성합니다. Py4J는 Python과 Java SparkContext 객체 간의 로컬 통신을 위해 드라이버에서만 사용됩니다. 대용량 데이터 전송은 다른 메커니즘을 통해 수행됩니다. Python의 RDD 변환은 Java의 PythonRDD 객체에 대한 변환으로 매핑됩니다. 원격 워커 머신에서 PythonRDD 객체는 Python 하위 프로세스를 시작하고 파이프를 사용하여 통신하며, 사용자의 코드와 처리할 데이터를 보냅니다.

> **Py4J**는 Python 인터프리터에서 실행되는 Python 프로그램이 JVM의 Java 객체에 동적으로 액세스할 수 있게 합니다. Java 객체가 Python 인터프리터에 있는 것처럼 메서드가 호출되고, Java 컬렉션은 표준 Python 컬렉션 메서드를 통해 액세스할 수 있습니다. Py4J는 Java 프로그램이 Python 객체를 다시 호출할 수도 있게 합니다.

## Spark 데이터 추상화

Python 프로그래밍 언어에서 데이터를 조작하려면 정수, 문자열, 리스트, 딕셔너리를 사용합니다. Spark에서 데이터를 조작하고 분석하려면 Spark 데이터셋으로 표현해야 합니다. Spark는 세 가지 유형의 데이터셋 추상화를 지원합니다:

- **RDD (Resilient Distributed Dataset)**:
  - 저수준 API
  - `RDD[T]`로 표시됨 (각 요소의 타입은 T)

- **DataFrame** (관계형 테이블과 유사):
  - 고수준 API
  - `Table(column_name_1, column_name_2, ...)`로 표시됨

- **Dataset** (관계형 테이블과 유사):
  - 고수준 API (PySpark에서는 사용 불가)

Dataset 데이터 추상화는 Java와 같은 강타입 언어에서 사용되며 PySpark에서는 지원되지 않습니다. RDD와 DataFrame은 다음 장에서 자세히 논의될 것이지만, 여기서 간략히 소개하겠습니다.

### RDD 예제

본질적으로 RDD는 데이터를 요소의 컬렉션으로 나타냅니다. 타입 T의 분산된 요소의 불변 집합으로, `RDD[T]`로 표시됩니다.

**간단한 RDD 예제:**

| RDD[Integer] | RDD[String] | RDD[(String, Integer)] |
|--------------|-------------|------------------------|
| 2 | "abc" | ('A', 4) |
| -730 | "fox is red" | ('B', 7) |
| 320 | "Python is cool" | ('ZZ', 9) |
| ... | ... | ... |

**복잡한 RDD 예제:**
각 요소가 (key, value) 쌍이며, 키는 String이고 값은 (Integer, Integer, Double) 삼중자입니다.

| RDD[(String, (Integer, Integer, Double))] |
|------------------------------------------|
| ("cat", (20, 40, 1.8)) |
| ("cat", (30, 10, 3.9)) |
| ("lion king", (27, 32, 4.5)) |
| ("python is fun", (2, 3, 0.6)) |
| ... |

### Spark RDD 연산

Spark RDD는 읽기 전용, 불변, 분산입니다. 일단 생성되면 변경할 수 없습니다: RDD에서 레코드를 추가, 삭제 또는 업데이트할 수 없습니다. 그러나 변환할 수 있습니다. RDD는 두 가지 유형의 연산을 지원합니다:

- **변환(Transformations)**: 소스 RDD를 하나 이상의 새 RDD로 변환
- **액션(Actions)**: 소스 RDD를 딕셔너리나 배열과 같은 비RDD 객체로 변환

### 변환 (Transformations)

Spark에서 변환은 기존 RDD(소스 RDD)를 가져와 변환을 적용하고 새 RDD(대상 RDD)를 생성하는 함수입니다. 예: `map()`, `flatMap()`, `groupByKey()`, `reduceByKey()`, `filter()`.

비공식적으로 변환을 다음과 같이 표현할 수 있습니다:
```
transformation: source_RDD[V] --> target_RDD[T]
```

RDD는 액션이 수행될 때까지 평가되지 않습니다: 변환은 지연 평가됩니다. 변환 중에 RDD가 실패하면, 변환의 데이터 계보가 RDD를 재구축합니다.

다음 예제는 일련의 변환을 보여줍니다:

```python
tuples = [('A', 7), ('A', 8), ('A', -4),
          ('B', 3), ('B', 9), ('B', -1),
          ('C', 1), ('C', 5)]
rdd = spark.sparkContext.parallelize(tuples)

# 음수 값 삭제
positives = rdd.filter(lambda x: x[1] > 0)
positives.collect()
# [('A', 7), ('A', 8), ('B', 3), ('B', 9), ('C', 1), ('C', 5)]

# groupByKey()를 사용하여 키별 합계와 평균 찾기
sum_and_avg = positives.groupByKey() \
    .mapValues(lambda v: (sum(v), float(sum(v))/len(v)))

# reduceByKey()를 사용하여 키별 합계와 평균 찾기
# 1. 키별 (합계, 개수) 생성
sum_count = positives.mapValues(lambda v: (v, 1))
# 2. 키별 (합계, 개수) 집계
sum_count_agg = sum_count.reduceByKey(lambda x, y:
     (x[0]+y[0], x[1]+y[1]))
# 3. 키별 합계와 평균 최종화
sum_and_avg = sum_count_agg.mapValues(
    lambda v: (v[0], float(v[0])/v[1]))
```

> **groupByKey() vs reduceByKey()**
>
> `groupByKey()` 변환은 RDD의 각 키에 대한 값을 단일 시퀀스로 그룹화하며, SQL GROUP BY 문과 유사합니다. 이 변환은 키당 값의 수가 수천 또는 수백만 개일 때 데이터가 Spark 서버 네트워크를 통해 전송되고 리듀서/워커에 수집되므로 메모리 부족(OOM) 오류를 일으킬 수 있습니다.
>
> 그러나 `reduceByKey()` 변환에서는 데이터가 각 파티션에서 결합되므로 Spark 서버 네트워크를 통해 전송할 각 파티션의 각 키에 대해 하나의 출력만 있습니다. 이로 인해 `groupByKey()`보다 더 확장 가능합니다. `reduceByKey()`는 연관적이고 교환적인 reduce 함수를 사용하여 각 키의 값을 병합합니다. 모든 값(키별)을 정확히 동일한 데이터 타입의 다른 값으로 결합합니다(이 제한은 `combineByKey()` 변환을 사용하면 극복할 수 있습니다). 전반적으로 `reduceByKey()`가 `groupByKey()`보다 더 확장 가능합니다. 이러한 문제에 대해서는 Chapter 4에서 더 자세히 다루겠습니다.

### 액션 (Actions)

Spark 액션은 비RDD 값을 생성하는 RDD 연산 또는 함수입니다. 비공식적으로 액션을 다음과 같이 표현할 수 있습니다:
```
action: RDD => non-RDD value
```

액션은 RDD의 평가를 트리거할 수 있습니다(기억하시듯이, RDD는 지연 평가됩니다). 그러나 액션의 출력은 구체적인 값입니다: 저장된 파일, 정수와 같은 값, 요소 수, 값 목록, 딕셔너리 등.

다음은 액션의 예입니다:

**reduce()**
주어진 `RDD[Integer]`의 값을 더하는 것과 같이 단일 값을 제공하기 위해 함수를 적용합니다.

**collect()**
`RDD[T]`를 타입 T의 리스트로 변환합니다.

**count()**
주어진 RDD의 요소 수를 찾습니다.

**saveAsTextFile()**
RDD 요소를 디스크에 저장합니다.

**saveAsMap()**
`RDD[(K, V)]` 요소를 `dict[K, V]`로 디스크에 저장합니다.

> **대용량 RDD에서 collect() 사용 주의**
>
> 이 책에서는 테스트, 디버깅, 교육 및 시연 목적으로 `RDD.collect()` 액션을 자주 사용했습니다. 그러나 일반적으로 꼭 필요한 경우가 아니면 프로덕션 서버에서 이 액션을 사용하지 않아야 합니다.
>
> `collect()` 연산이 RDD에서 호출되면, 전체 RDD가 드라이버 프로그램으로 복사됩니다. 데이터셋이 너무 커서 메모리에 맞지 않으면 메모리 예외가 발생합니다. 이런 위험이 있다면 `collect()` 대신 `take()` 또는 `takeSample()` 액션을 사용해야 합니다. 예를 들어 `RDD.take(N)`은 RDD의 첫 N개 요소를 반환하고 `DataFrame.take(N)`은 DataFrame의 첫 N개 행을 Row 객체의 리스트로 반환합니다.
>
> 요약하면, `RDD.collect()`는 이 RDD의 모든 요소를 포함하는 리스트를 반환합니다. Spark 문서에 따르면, "이 메서드는 결과 배열이 작을 것으로 예상되는 경우에만 사용해야 합니다. 모든 데이터가 드라이버의 메모리에 로드되기 때문입니다." 대용량 RDD에서 `collect()`를 사용하면 OOM 예외가 발생할 수 있습니다.
>
> 모든 RDD 요소를 조작해야 하는 경우, `collect()`를 사용하는 대신 `map()`, `filter()`, `flatMap()` 또는 `foreach(func)`와 같은 변환을 사용할 수 있는지 고려하세요.

### DataFrame 예제

RDD와 유사하게 Spark의 DataFrame은 불변 분산 데이터 컬렉션입니다. 그러나 RDD와 달리 데이터는 관계형 데이터베이스의 테이블처럼 명명된 열로 구성됩니다. 이는 대규모 데이터셋의 처리를 더 쉽게 만들기 위한 것입니다. DataFrame을 사용하면 프로그래머가 분산 데이터 컬렉션에 구조를 부여하여 더 높은 수준의 추상화를 가능하게 합니다. 또한 RDD보다 CSV 및 JSON 파일 처리를 훨씬 쉽게 만듭니다.

다음 DataFrame 예제는 세 개의 열을 가지고 있습니다:

```
DataFrame[name, age, salary]
name: String, age: Integer, salary: Integer

+-----+----+---------+
| name| age|   salary|
+-----+----+---------+
| bob| 33|    45000|
| jeff| 44|    78000|
| mary| 40|    67000|
| ...| ...|      ...|
+-----+----+---------+
```

DataFrame은 Hive 테이블, 구조화된 데이터 파일(SDF), 외부 데이터베이스, 기존 RDD 등 다양한 소스에서 생성할 수 있습니다. DataFrame API는 R의 DataFrame과 Python의 pandas에서 영감을 받아 현대 빅데이터 및 데이터 과학 애플리케이션을 위해 설계되었습니다.

Spark SQL은 다음을 포함하는 광범위한 강력한 DataFrame 연산 세트를 제공합니다:

- 집계 함수(min, max, sum, average 등)
- 컬렉션 함수
- 수학 함수
- 정렬 함수
- 문자열 함수
- 사용자 정의 함수(UDF)

예를 들어, CSV 파일을 쉽게 읽고 DataFrame을 생성할 수 있습니다:

```python
# 입력 경로 정의
virus_input_path = "s3://mybucket/projects/cases/case.csv"

# CSV 파일을 읽고 DataFrame 생성
cases_dataframe = spark.read.load(virus_input_path, format="csv",
   sep=",", inferSchema="true", header="true")

# 생성된 DataFrame의 처음 3개 행 표시
cases_dataframe.show(3)
+-------+-------+-----------+--------------+---------+
|case_id|country|       city|infection_case|confirmed|
+-------+-------+-----------+--------------+---------+
| C0001|     USA|   New York|       contact|      175|
+-------+-------+-----------+--------------+---------+
| C0008|     USA| New Jersey|       unknown|       25|
+-------+-------+-----------+--------------+---------+
| C0009|     USA| Cupertino|        contact|      100|
+-------+-------+-----------+--------------+---------+
```

케이스 수로 내림차순 정렬하려면 `sort()` 함수를 사용합니다:

```python
# F.desc 함수를 사용하여 정렬
from pyspark.sql import functions as F
cases_dataframe.sort(F.desc("confirmed")).show()
+-------+-------+-----------+--------------+---------+
|case_id|country|       city|infection_case|confirmed|
+-------+-------+-----------+--------------+---------+
| C0001|     USA|   New York|       contact|      175|
+-------+-------+-----------+--------------+---------+
| C0009|     USA| Cupertino|        contact|      100|
+-------+-------+-----------+--------------+---------+
| C0008|     USA| New Jersey|       unknown|       25|
+-------+-------+-----------+--------------+---------+
```

행을 쉽게 필터링할 수도 있습니다:

```python
cases_dataframe.filter((cases_dataframe.confirmed > 100) &
                       (cases_dataframe.country == 'USA')).show()

+-------+-------+-----------+--------------+---------+
|case_id|country|       city|infection_case|confirmed|
+-------+-------+-----------+--------------+---------+
| C0001|     USA|   New York|       contact|      175|
+-------+-------+-----------+--------------+---------+
...
```

Spark DataFrame의 강력함을 더 잘 이해하기 위해 예제를 살펴보겠습니다. DataFrame을 생성하고 부서별 직원이 일한 시간의 평균과 합계를 찾겠습니다:

```python
# 필요한 라이브러리 임포트
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, sum

# SparkSession을 사용하여 DataFrame 생성
spark = SparkSession.builder.appName("demo").getOrCreate()
dept_emps = [("Sales", "Barb", 40), ("Sales", "Dan", 20),
             ("IT", "Alex", 22), ("IT", "Jane", 24),
             ("HR", "Alex", 20), ("HR", "Mary", 30)]
df = spark.createDataFrame(dept_emps, ["dept", "name", "hours"])

# 같은 부서를 그룹화하고, 시간을 집계하고, 평균 계산
averages = df.groupBy("dept") \
   .agg(avg("hours").alias('average'),
        sum("hours").alias('total'))

# 최종 실행 결과 표시
averages.show()
+-----+--------+------+
| dept| average| total|
+-----+--------+------+
|Sales|    30.0|  60.0|
|   IT|    23.0|  46.0|
|   HR|    25.0|  50.0|
+-----+--------+------+
```

보시다시피, Spark의 DataFrame은 간단하지만 강력한 함수로 수십억 개의 행을 조작할 만큼 강력합니다.

## PySpark 셸 사용하기

PySpark를 사용하는 두 가지 주요 방법이 있습니다:

- **PySpark 셸 사용** (테스트 및 대화형 프로그래밍용)
- **자체 포함된 애플리케이션에서 PySpark 사용**. 이 경우 PySpark API를 사용하여 Python 드라이버 프로그램(예: my_pyspark_program.py)을 작성한 다음 spark-submit 명령으로 실행합니다:

```bash
export SUBMIT=$SPARK_HOME/bin/spark-submit
$SUBMIT [options] my_pyspark_program.py <parameters>
```

여기서 `<parameters>`는 PySpark(my_pyspark_program.py) 프로그램에서 사용하는 매개변수 목록입니다.

이 섹션에서는 Python 사용자를 위한 Spark의 대화형 셸에 초점을 맞출 것입니다. 이는 데이터를 대화형으로 분석하고 결과를 즉시 볼 수 있는 강력한 도구입니다(Spark는 Scala 셸도 제공합니다). PySpark 셸은 Spark의 단일 머신 설치와 클러스터 설치 모두에서 작동합니다.

셸을 시작하려면:

```bash
export SPARK_HOME=<spark-installation-directory>
$SPARK_HOME/bin/pyspark
```

예:

```bash
export SPARK_HOME="/home/spark"
$SPARK_HOME/bin/pyspark
Python 3.7.2

Welcome to Spark version 3.1.2
Using Python version 3.7.2
SparkSession available as spark.
SparkContext available as sc
>>>
```

### PySpark 셸 시작

PySpark 셸에 들어가려면 다음과 같이 pyspark를 실행합니다:

```bash
$SPARK_HOME/bin/pyspark
Welcome to
      ____              __
     / __/__ ___ _____/ /__
    _\ \/ _ \/ _ `/ __/ '_/
   /__ / .__/\_,_/_/ /_/\_\   version 3.1.2
      /_/

SparkSession available as 'spark'.
SparkContext available as 'sc'.
>>> sc.version
'3.1.2'
>>> spark.version
'3.1.2'
```

PySpark 셸에 들어가면 SparkSession의 인스턴스가 `spark` 변수로 생성되고 SparkContext의 인스턴스가 `sc` 변수로 생성됩니다. 이 장의 앞부분에서 배웠듯이, SparkSession은 Dataset 및 DataFrame API로 Spark 프로그래밍을 위한 진입점입니다. SparkSession은 DataFrame 생성, DataFrame을 테이블로 등록, 테이블에 대한 SQL 실행, 테이블 캐싱, CSV, JSON, Parquet 파일 읽기에 사용할 수 있습니다.

### 컬렉션에서 RDD 생성

Spark를 사용하면 파일과 컬렉션(배열 및 리스트와 같은 데이터 구조)에서 새 RDD를 생성할 수 있습니다. 여기서는 `SparkContext.parallelize()`를 사용하여 컬렉션(data로 표현됨)에서 새 RDD를 생성합니다:

```python
>>> data = [
    ("fox", 6), ("dog", 5), ("fox", 3), ("dog", 8),
    ("cat", 1), ("cat", 2), ("cat", 3), ("cat", 4)
]

>>># PySpark 셸에서 제공하는 SparkContext (sc) 사용
>>># rdd로 RDD 생성
>>> rdd = sc.parallelize(data)
>>> rdd.collect()
[
  ('fox', 6), ('dog', 5), ('fox', 3), ('dog', 8),
  ('cat', 1), ('cat', 2), ('cat', 3), ('cat', 4)
]
>>> rdd.count()
8
```

### 키 값의 집계 및 병합

`reduceByKey()` 변환은 값을 병합하고 집계하는 데 사용됩니다. 이 예제에서 x와 y는 동일한 키의 값을 참조합니다:

```python
>>> sum_per_key = rdd.reduceByKey(lambda x, y : x+y)
>>> sum_per_key.collect()
[
  ('fox', 9),
  ('dog', 13),
  ('cat', 10)
]
```

이 변환의 소스 RDD는 (key, value) 쌍으로 구성되어야 합니다. `reduceByKey()`는 연관적이고 교환적인 reduce 함수를 사용하여 각 키의 값을 병합합니다.
 쌍으로 구성되어야 합니다. `groupByKey()`는 RDD의 각 키에 대한 값을 단일 시퀀스로 그룹화하고, numPartitions 파티션으로 결과 RDD를 해시 파티셔닝합니다.

> **참고**: 합계나 평균과 같은 집계를 수행하기 위해 `groupByKey()` 변환을 사용하여 그룹화하는 경우, `reduceByKey()` 또는 `aggregateByKey()`를 사용하면 훨씬 더 나은 성능을 얻을 수 있습니다.

### 유사한 키에 대한 값 집계

각 키에 대한 값을 집계하고 합산하려면 `mapValues()` 변환과 `sum()` 함수를 사용할 수 있습니다:

```python
>>> aggregated = grouped.mapValues(lambda values : sum(values))
>>> aggregated.collect()
[
  ('fox', 9),
  ('dog', 13),
  ('cat', 10)
]
```

값을 집계하고 합산하는 데 여러 가지 선택이 있습니다: `reduceByKey()` 및 `groupByKey()` 등. 일반적으로 `reduceByKey()` 변환이 `groupByKey()` 변환보다 효율적입니다. 이에 대한 자세한 내용은 Chapter 4에서 제공됩니다.

다음 장에서 볼 수 있듯이, Spark는 RDD를 새 RDD로 변환할 수 있는 다른 많은 강력한 변환을 가지고 있습니다. 앞서 언급했듯이, RDD는 읽기 전용, 불변, 분산입니다. RDD 변환은 새 RDD에 대한 포인터를 반환하고 RDD 간에 종속성을 생성할 수 있습니다.

> **서버리스 Spark**
>
> 자체 전용 Spark 클러스터를 설정할 예산이 없다면 Amazon의 AWS Glue 또는 Databricks의 Serverless Spark를 사용할 수 있습니다. 이 두 옵션 모두 빅데이터 및 대화형 데이터 과학 애플리케이션의 운영 복잡성과 비용을 줄입니다.
>
> 예를 들어, AWS Glue를 사용하여 PySpark 작업을 생성한 다음 동적 클러스터에 제출할 수 있습니다. 클러스터를 소유하지 않고 PySpark 작업의 컴퓨팅 시간에 대해서만 비용을 지불합니다.
>
> 서버리스 Spark는 Amazon 및 Databricks와 같은 클라우드 서비스에서 제공하는 사전 정의된 클러스터 풀을 사용하여 운영 비용을 줄이는 데 도움이 될 수 있습니다.

> **PySpark를 위한 데이터 분석 도구**
>
> **Jupyter**: Jupyter는 프로그램을 테스트하고 프로토타이핑하는 훌륭한 도구입니다. PySpark는 Jupyter 노트북에서도 사용할 수 있습니다. 탐색적 데이터 분석에 매우 실용적입니다.
>
> **Apache Zeppelin**: Zeppelin은 SQL, Python, Scala 등으로 데이터 기반의 대화형 데이터 분석 및 협업 문서를 가능하게 하는 웹 기반 노트북입니다.

## DataFrame을 사용한 ETL 예제

데이터 분석 및 컴퓨팅에서 ETL은 하나 이상의 소스에서 소스와 다르게 또는 다른 컨텍스트에서 데이터를 표현하는 대상 시스템으로 데이터를 복사하는 일반적인 절차입니다. 여기서는 Spark가 ETL을 가능하고 쉽게 만드는 방법을 보여드리겠습니다.

이 ETL 예제에서는 JSON 형식의 2010 인구 조사 데이터(census_2010.json)를 사용합니다:

```bash
$ wc -l census_2010.json
101 census_2010.json

$ head -5 census_2010.json
{"females": 1994141, "males": 2085528, "age": 0, "year": 2010}
{"females": 1997991, "males": 2087350, "age": 1, "year": 2010}
{"females": 2000746, "males": 2088549, "age": 2, "year": 2010}
{"females": 2002756, "males": 2089465, "age": 3, "year": 2010}
{"females": 2004366, "males": 2090436, "age": 4, "year": 2010}
```

ETL 프로세스를 정의해 보겠습니다:

**추출 (Extraction)**
먼저 주어진 JSON 문서에서 DataFrame을 생성합니다.

**변환 (Transformation)**
그런 다음 데이터를 필터링하고 노인(age > 54)의 레코드를 유지합니다. 다음으로 남성과 여성의 합계인 total이라는 새 열을 추가합니다.

**로드 (Loading)**
마지막으로 수정된 DataFrame을 MySQL 데이터베이스에 쓰고 로드 프로세스를 확인합니다.

### 추출

적절한 추출을 수행하려면 먼저 SparkSession 클래스의 인스턴스를 생성해야 합니다:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder \
    .master("local") \
    .appName("ETL") \
    .getOrCreate()
```

다음으로 JSON을 읽고 DataFrame을 생성합니다:

```python
>>> input_path = "census_2010.json"
>>> census_df = spark.read.json(input_path)
>>> census_df.count()
101
>>> census_df.show(200)
+---+-------+-------+----+
|age|females| males|year|
+---+-------+-------+----+
|  0|1994141|2085528|2010|
|  1|1997991|2087350|2010|
|  2|2000746|2088549|2010|
...
| 54|2221350|2121536|2010|
| 55|2167706|2059204|2010|
| 56|2106460|1989505|2010|
...
| 98|  35778|   8321|2010|
| 99|  25673|   4612|2010|
+---+-------+-------+----+
only showing top 100 rows
```

### 변환

변환에는 요구 사항에 맞게 데이터를 정리, 형식화 또는 계산하는 많은 프로세스가 포함될 수 있습니다. 예를 들어, 누락되거나 중복된 데이터를 제거하고, 열을 결합하여 새 열을 만들거나, 특정 행이나 열을 필터링할 수 있습니다.

추출 프로세스를 통해 DataFrame을 생성하면 노인만 선택하는 것과 같은 많은 유용한 변환을 수행할 수 있습니다:

```python
>>> seniors = census_df[census_df['age'] > 54]
>>> seniors.count()
46
>>> seniors.show(200)
+---+-------+-------+----+
|age|females| males|year|
+---+-------+-------+----+
| 55|2167706|2059204|2010|
| 56|2106460|1989505|2010|
| 57|2048896|1924113|2010|
...
| 98|  35778|   8321|2010|
| 99|  25673|   4612|2010|
|100|  51007|   9506|2010|
+---+-------+-------+----+
```

다음으로, 남성과 여성의 수를 합산하는 total이라는 새 집계 열을 생성합니다:

```python
>>> from pyspark.sql.functions import lit
>>> seniors_final = seniors.withColumn('total',
  lit(seniors.males + seniors.females))
>>> seniors_final.show(200)
+---+-------+-------+----+-------+
|age|females| males|year|  total|
+---+-------+-------+----+-------+
| 55|2167706|2059204|2010|4226910|
| 56|2106460|1989505|2010|4095965|
| 57|2048896|1924113|2010|3973009|
...
| 98|  35778|   8321|2010|  44099|
| 99|  25673|   4612|2010|  30285|
|100|  51007|   9506|2010|  60513|
+---+-------+-------+----+-------+
```

### 로드

로드 프로세스는 변환 단계의 최종 출력을 저장하거나 쓰는 것을 포함합니다. 여기서는 seniors_final DataFrame을 MySQL 테이블에 씁니다:

```python
seniors_final\
  .write\
  .format("jdbc")\
  .option("driver", "com.mysql.jdbc.Driver")\
  .mode("overwrite")\
  .option("url", "jdbc:mysql://localhost/testdb")\
  .option("dbtable", "seniors")\
  .option("user", "root")\
  .option("password", "root_password")\
  .save()
```

로드의 최종 단계는 로드 프로세스를 확인하는 것입니다:

```bash
$ mysql -uroot -p
Enter password: <password>
Your MySQL connection id is 9
Server version: 5.7.30 MySQL Community Server (GPL)

mysql> use testdb;
Database changed
mysql> select * from seniors;
+------+---------+---------+------+---------+
| age  | females | males   | year | total   |
+------+---------+---------+------+---------+
|   55 | 2167706 | 2059204 | 2010 | 4226910 |
|   56 | 2106460 | 1989505 | 2010 | 4095965 |
|   57 | 2048896 | 1924113 | 2010 | 3973009 |
...
|   98 |   35778 |    8321 | 2010 |   44099 |
|   99 |   25673 |    4612 | 2010 |   30285 |
|  100 |   51007 |    9506 | 2010 |   60513 |
+------+---------+---------+------+---------+
46 rows in set (0.00 sec)
```

## 요약

이 장의 주요 포인트를 요약해 보겠습니다:

- **Spark**는 인메모리 작업으로 인해 빠르고 강력한 통합 분석 엔진(기존 Hadoop MapReduce보다 최대 100배 빠름)이며, 견고하고 분산된 내결함성 데이터 추상화(RDD 및 DataFrame이라고 함)를 제공합니다. Spark는 MLlib(머신 러닝 라이브러리) 및 GraphX(그래프 라이브러리) 패키지를 통해 머신 러닝 및 그래프 분석의 세계와 통합됩니다.

- **Java, Scala, R, Python**의 네 가지 프로그래밍 언어로 Spark의 변환 및 액션을 사용할 수 있습니다. PySpark(Spark를 위한 Python API)는 빅데이터 문제를 해결하고 데이터를 원하는 결과와 형식으로 효율적으로 변환하는 데 사용할 수 있습니다.

- **빅데이터**는 Spark의 데이터 추상화(RDD, DataFrame, Dataset—모두 분산 데이터셋)를 사용하여 표현할 수 있습니다.

- **대화형 Spark 프로그래밍**을 위해 PySpark 셸(명령줄에서 pyspark 명령 사용)에서 PySpark를 실행할 수 있습니다. PySpark 셸을 사용하면 RDD와 DataFrame을 생성하고 조작할 수 있습니다.

- **spark-submit 명령**을 사용하여 독립형 PySpark 애플리케이션을 Spark 클러스터에 제출할 수 있습니다. PySpark를 사용하는 자체 포함된 애플리케이션은 프로덕션 환경에 배포됩니다.

- Spark는 빅데이터 문제를 해결하기 위한 많은 변환과 액션을 제공하며, 성능이 다릅니다(예: `reduceByKey()` 대 `groupByKey()` 및 `combineByKey()` 대 `groupByKey()`).

다음 장에서는 몇 가지 중요한 Spark 변환에 대해 살펴봅니다.
