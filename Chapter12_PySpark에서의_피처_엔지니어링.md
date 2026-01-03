# Chapter 12: PySpark의 피처 엔지니어링 (Feature Engineering in PySpark)

이 장에서는 머신러닝 모델을 구축할 때 데이터의 **피처**(자동차 가격, 유전자 값, 헤모글로빈 수치, 교육 수준 등 측정 가능한 속성)를 다루는 **디자인 패턴**을 다룹니다(피처 엔지니어링이라고도 함).

피처를 추출, 변환, 선택하는 이러한 프로세스는 효과적인 머신러닝 모델을 구축하는 데 필수적입니다. **피처 엔지니어링은 머신러닝에서 가장 중요한 주제 중 하나**입니다. 미래를 예측하는 모델의 성공 또는 실패는 주로 선택한 피처에 달려 있기 때문입니다.

Spark는 선형 회귀, 로지스틱 회귀, 의사결정 트리 등 많은 잘 알려진 알고리즘에 대한 포괄적인 머신러닝 API를 제공합니다. 이 장의 목표는 모든 종류의 머신러닝 파이프라인을 구축하는 데 사용할 수 있는 PySpark의 **기본 도구와 기술**을 제시하는 것입니다.

> **참고**: 이 장의 목표는 선형 회귀, 주성분 분석, 서포트 벡터 머신과 같은 유명한 머신러닝 알고리즘을 소개하는 것이 아닙니다. 대신, 데이터 정리 및 다양한 머신러닝 알고리즘을 위한 모델 구축에 사용할 수 있는 **도구**(정규화, 표준화, 문자열 인덱싱 등)를 제공하는 것입니다.

> **소스 코드**
> 이 장의 완전한 프로그램은 책의 GitHub 저장소에서 이용 가능합니다.

---

## 이 장에서 다루는 토픽

- 새로운 파생 피처 추가
- UDF 생성 및 적용
- 파이프라인 생성
- 데이터 이진화
- 데이터 대체 (Imputation)
- 토큰화
- 표준화
- 정규화
- 문자열 인덱싱
- 벡터 어셈블리
- 버케팅
- 로그 변환
- 원-핫 인코딩
- TF-IDF
- 피처 해싱
- SQL 변환 적용

---

## 피처 엔지니어링 소개 (Introduction to Feature Engineering)

Jason Brownlee은 피처 엔지니어링을 다음과 같이 정의합니다:

> "원시 데이터를 예측 모델에 기본 문제를 더 잘 나타내는 피처로 변환하여, 보이지 않는 데이터에 대한 모델 정확도를 개선하는 프로세스"

### 피처란?

데이터가 행과 열의 행렬로 표현된다고 가정합니다. 머신러닝에서:
- **열(Column)** = **피처** (나이, 성별, 교육, 심박수, 혈압 등)
- **행(Row)** = 데이터셋의 **인스턴스** (즉, 레코드)

데이터의 피처는 구축하고 사용하는 예측 모델과 달성할 수 있는 결과에 직접적인 영향을 미칩니다. **데이터 과학자는 시간의 약 절반을 데이터 준비에 사용**하며, 피처 엔지니어링은 이 중 중요한 부분입니다.

### 머신러닝 모델 구축의 주요 단계

1. **요구사항 수집** 및 문제 정의
2. **데이터 선택** (데이터 수집, 통합, 비정규화)
3. **데이터 전처리** (형식 지정, 정리, 샘플링)
4. **데이터 변환** (피처 엔지니어링 수행) ← **이 장에서 다루는 부분**
5. **데이터 모델링** (훈련/테스트 세트 분할, 모델 생성, 평가 및 튜닝)
6. **구축된 모델을 사용하여 쿼리 데이터에 대한 예측** 수행

*그림 12-1. 피처 엔지니어링*

### Spark API의 피처 작업 알고리즘 그룹

- **추출 (Extraction)**: "원시" 데이터에서 피처를 추출하는 알고리즘
- **변환 (Transformation)**: 피처를 스케일링, 변환 또는 수정하는 알고리즘
- **선택 (Selection)**: 더 큰 피처 집합에서 하위 집합을 선택하는 알고리즘
- **지역 민감 해싱 (LSH)**: 유사한 항목을 그룹화하는 알고리즘

### 데이터 변환 이유

**필수 변환 (Mandatory transformations)**
데이터 호환성 이유로 문제(예: 머신러닝 모델 구축)를 해결하는 데 필요한 변환:

- **비숫자 피처를 숫자 피처로 변환**: 피처에 비숫자 값이 있으면 평균, 합계, 중앙값 계산이 불가능합니다. 마찬가지로 문자열에 대해 행렬 곱셈을 수행할 수 없으며 먼저 숫자 표현으로 변환해야 합니다.
- **입력을 고정 크기로 조정**: 일부 선형 모델과 피드포워드 신경망은 고정된 수의 입력 노드를 가지므로 입력 데이터는 항상 동일한 크기여야 합니다.

**선택적 변환 (Optional transformations)**
머신러닝 모델이 더 잘 수행되도록 도울 수 있는 변환:

- 다른 데이터 변환을 적용하기 전에 텍스트를 소문자로 변경
- 토큰화 및 불필요한 단어 제거("of", "a", "and", "the", "so" 등)
- 숫자 피처 정규화

---

## 새로운 피처 추가 (Adding New Features)

머신러닝 알고리즘에 필요한 **파생 피처**를 데이터셋에 추가하려면 `DataFrame.withColumn()` 함수를 사용할 수 있습니다.

```python
# SparkSession을 'spark'로 사용 가능
>>> column_names = ["emp_id", "salary"]
>>> records = [(100, 120000), (200, 170000), (300, 150000)]
>>> df = spark.createDataFrame(records, column_names)
>>> df.show()
+------+------+
|emp_id|salary|
+------+------+
|   100|120000|
|   200|170000|
|   300|150000|
+------+------+

# withColumn()을 사용하여 새 열/피처 추가
>>> df2 = df.withColumn("bonus", df.salary * 0.05)
>>> df2.show()
+------+------+------+
|emp_id|salary| bonus|
+------+------+------+
|   100|120000|6000.0|
|   200|170000|8500.0|
|   300|150000|7500.0|
+------+------+------+
```

---

## UDF 적용 (Applying UDFs)

PySpark가 필요한 함수를 제공하지 않는 경우, 자체 Python 함수를 정의하고 `spark.udf.register()`를 사용하여 Spark SQL의 DSL에 **사용자 정의 함수(UDF)** 로 등록할 수 있습니다.

**어노테이션을 사용한 UDF 생성:**

```python
from pyspark.sql.functions import udf

>>> @udf("integer")
... def tripled(num):
...     return 3*int(num)
...
>>> df2 = df.withColumn('tripled_col', tripled(df.salary))
>>> df2.show()
+------+------+-----------+
|emp_id|salary|tripled_col|
+------+------+-----------+
|   100|120000|     360000|
|   200|170000|     510000|
|   300|150000|     450000|
+------+------+-----------+
```

- `tripled()` 함수는 UDF이며 반환 유형은 `integer`
- `tripled_col`은 파생 피처

---

## 파이프라인 생성 (Creating Pipelines)

머신러닝 알고리즘에서 여러 **단계(stage)** 를 함께 연결하고 순서대로 실행할 수 있습니다.

*그림 12-2. 세 단계로 구성된 샘플 파이프라인*

### 파이프라인 단계 예

| 단계 | 설명 |
|------|------|
| Stage-1 | `dept` 열을 레이블 인코딩 또는 문자열 인덱싱 (`dept_index` 열 생성) |
| Stage-2 | `education` 열을 레이블 인코딩 또는 문자열 인덱싱 (`education_index` 열 생성) |
| Stage-3 | 인덱싱된 `education_index` 열을 원-핫 인코딩 (`education_OHE` 열 생성) |

### 파이프라인 구현 예제

```python
# DataFrame 생성
df = spark.createDataFrame([
    (1, 'CS', 'MS'),
    (2, 'MATH', 'PHD'),
    (3, 'MATH', 'MS'),
    (4, 'CS', 'MS'),
    (5, 'CS', 'PHD'),
    (6, 'ECON', 'BS'),
    (7, 'ECON', 'BS'),
], ['id', 'dept', 'education'])

from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer
from pyspark.ml.feature import OneHotEncoder

# Stage 1: `dept` 열을 숫자로 변환
stage_1 = StringIndexer(inputCol='dept', outputCol='dept_index')

# Stage 2: `education` 열을 숫자로 변환
stage_2 = StringIndexer(inputCol='education', outputCol='education_index')

# Stage 3: 숫자 열 `education_index`를 원-핫 인코딩
stage_3 = OneHotEncoder(inputCols=['education_index'],
                        outputCols=['education_OHE'])

# 파이프라인 설정: 단계를 함께 연결
pipeline = Pipeline(stages=[stage_1, stage_2, stage_3])

# 파이프라인 모델 피팅 및 정의된 대로 데이터 변환
pipeline_model = pipeline.fit(df)

# 변환된 데이터 보기
final_df = pipeline_model.transform(df)
final_df.show(truncate=False)
+---+----+---------+----------+---------------+-------------+
|id |dept|education|dept_index|education_index|education_OHE|
+---+----+---------+----------+---------------+-------------+
|1  |CS  |MS       |0.0       |0.0            |(2,[0],[1.0])|
|2  |MATH|PHD      |2.0       |2.0            |(2,[],[])    |
|3  |MATH|MS       |2.0       |0.0            |(2,[0],[1.0])|
|4  |CS  |MS       |0.0       |0.0            |(2,[0],[1.0])|
|5  |CS  |PHD      |0.0       |2.0            |(2,[],[])    |
|6  |ECON|BS       |1.0       |1.0            |(2,[1],[1.0])|
|7  |ECON|BS       |1.0       |1.0            |(2,[1],[1.0])|
+---+----+---------+----------+---------------+-------------+
```

---

## 데이터 이진화 (Binarizing Data)

**데이터 이진화**는 특정 임계값에 따라 피처 값을 **0 또는 1로 설정**하는 것을 의미합니다:
- 임계값보다 큰 값 → 1
- 임계값 이하의 값 → 0

```python
from pyspark.ml.feature import Binarizer

raw_df = spark.createDataFrame([
    (1, 0.1), (2, 0.2), (3, 0.5),
    (4, 0.8), (5, 0.9), (6, 1.1)
], ["id", "feature"])

# threshold=0.5로 Binarizer 생성
>>> binarizer = Binarizer(threshold=0.5, inputCol="feature",
                          outputCol="binarized_feature")

>>> binarized_df = binarizer.transform(raw_df)
>>> binarized_df.show(truncate=False)
+---+-------+-----------------+
|id |feature|binarized_feature|
+---+-------+-----------------+
|1  |0.1    |0.0              |
|2  |0.2    |0.0              |
|3  |0.5    |0.0              |
|4  |0.8    |1.0              |
|5  |0.9    |1.0              |
|6  |1.1    |1.0              |
+---+-------+-----------------+
```

---

## 대체 (Imputation)

Spark의 **Imputer**는 **결측값을 채우는** 대체 변환기입니다.

### 결측값 처리 방법

1. **인스턴스 삭제**: 결측 피처가 있으면 인스턴스 삭제 (좋은 방법이 아님)
2. **평균값으로 채우기**: 결측 피처에 대해 해당 피처의 평균값을 찾아 채움
3. **대체 (Imputation)**: 결측값을 추론 (종종 최선의 전략)

### Imputer 사용 예제

```python
>>> df = spark.createDataFrame([
...     (1, 12.0, 5.0),
...     (2, 7.0, 10.0),
...     (3, 10.0, 12.0),
...     (4, 5.0, float("nan")),
...     (5, 6.0, None),
...     (6, float("nan"), float("nan")),
...     (7, None, None)
... ], ["id", "col1", "col2"])

>>> from pyspark.ml.feature import Imputer
>>> imputer = Imputer(inputCols=["col1", "col2"],
                      outputCols=["col1_out", "col2_out"])
>>> model = imputer.fit(df)
>>> transformed = model.transform(df)
>>> transformed.show(truncate=False)
+---+----+----+--------+--------+
|id |col1|col2|col1_out|col2_out|
+---+----+----+--------+--------+
|1  |12.0|5.0 |12.0    |5.0     |
|2  |7.0 |10.0|7.0     |10.0    |
|3  |10.0|12.0|10.0    |12.0    |
|4  |5.0 |NaN |5.0     |9.0     |
|5  |6.0 |null|6.0     |9.0     |
|6  |NaN |NaN |8.0     |9.0     |
|7  |null|null|8.0     |9.0     |
+---+----+----+--------+--------+
```

**결측값 계산 방법 (기본 전략: "mean"):**
```
col1: (12.0+7.0+10.0+5.0+6.0) / 5 = 40 / 5 = 8.0
col2: (5.0+10.0+12.0) / 3 = 27.0 / 3 = 9.0
```

---

## 토큰화 (Tokenization)

**토큰화**는 텍스트를 개별 용어(단어)로 분할하는 프로세스입니다.

```python
from pyspark.ml.feature import Tokenizer

tokenizer = Tokenizer(inputCol="sentence", outputCol="words")
tokenized = tokenizer.transform(df)
```

---

## 표준화 (Standardization)

**표준화**는 피처를 단위 분산과 0 평균을 갖도록 스케일링합니다.

```python
from pyspark.ml.feature import StandardScaler

scaler = StandardScaler(inputCol="features", outputCol="scaledFeatures",
                        withStd=True, withMean=True)
scalerModel = scaler.fit(df)
scaledData = scalerModel.transform(df)
```

---

## 정규화 (Normalization)

**정규화**는 각 벡터를 단위 노름을 갖도록 스케일링합니다.

```python
from pyspark.ml.feature import Normalizer

normalizer = Normalizer(inputCol="features", outputCol="normFeatures", p=2.0)
normalizedData = normalizer.transform(df)
```

---

## 문자열 인덱싱 (String Indexing)

**StringIndexer**는 문자열 열을 레이블 인덱스 열로 인코딩합니다.

```python
from pyspark.ml.feature import StringIndexer

indexer = StringIndexer(inputCol="category", outputCol="categoryIndex")
indexed = indexer.fit(df).transform(df)
```

---

## 벡터 어셈블리 (Vector Assembly)

**VectorAssembler**는 주어진 열 목록을 **단일 벡터 열**로 결합합니다.

```python
from pyspark.ml.feature import VectorAssembler

assembler = VectorAssembler(inputCols=["hour", "mobile", "userFeatures"],
                           outputCol="features")
output = assembler.transform(df)
```

---

## 버케팅 (Bucketing)

**Bucketizer**는 연속 피처를 피처 버킷으로 변환합니다.

```python
from pyspark.ml.feature import Bucketizer

splits = [-float("inf"), -0.5, 0.0, 0.5, float("inf")]
bucketizer = Bucketizer(splits=splits, inputCol="features", outputCol="bucketedFeatures")
bucketedData = bucketizer.transform(df)
```

---

## 원-핫 인코딩 (One-Hot Encoding)

**OneHotEncoder**는 레이블 인덱스 열을 이진 벡터 열에 매핑합니다.

```python
from pyspark.ml.feature import OneHotEncoder

encoder = OneHotEncoder(inputCols=["categoryIndex"], outputCols=["categoryVec"])
encoded = encoder.fit(df).transform(df)
```

---

## TF-IDF

**TF-IDF**는 말뭉치의 문서에 대한 용어의 중요성을 반영합니다.

```python
from pyspark.ml.feature import HashingTF, IDF

hashingTF = HashingTF(inputCol="words", outputCol="rawFeatures", numFeatures=20)
featurizedData = hashingTF.transform(wordsData)

idf = IDF(inputCol="rawFeatures", outputCol="features")
idfModel = idf.fit(featurizedData)
rescaledData = idfModel.transform(featurizedData)
```

---

## 피처 해싱 (Feature Hashing)

**FeatureHasher**는 피처 집합을 지정된 차원의 피처 벡터로 투영합니다.

```python
from pyspark.ml.feature import FeatureHasher

hasher = FeatureHasher(inputCols=["real", "bool", "stringNum", "string"],
                       outputCol="features")
featurized = hasher.transform(df)
```

---

## SQL 변환 적용

```python
from pyspark.ml.feature import SQLTransformer

sqlTrans = SQLTransformer(
    statement="SELECT *, (v1 + v2) AS v3, (v1 * v2) AS v4 FROM __THIS__"
)
output = sqlTrans.transform(df)
```

---

## 요약 (Summary)

이 장에서는 머신러닝 모델을 구축하기 위해 피처를 작업하는 **피처 엔지니어링**의 디자인 패턴을 다루었습니다.

**다룬 주요 토픽:**

| 토픽 | 설명 |
|------|------|
| **새로운 피처 추가** | `withColumn()`을 사용한 파생 피처 생성 |
| **UDF** | 사용자 정의 함수 생성 및 적용 |
| **파이프라인** | 여러 변환 단계 연결 |
| **이진화** | 임계값 기반 0/1 변환 |
| **대체 (Imputation)** | 결측값 채우기 (평균/중앙값) |
| **토큰화** | 텍스트를 단어로 분할 |
| **표준화** | 단위 분산 및 0 평균으로 스케일링 |
| **정규화** | 단위 노름으로 스케일링 |
| **문자열 인덱싱** | 문자열을 숫자 인덱스로 변환 |
| **벡터 어셈블리** | 여러 열을 단일 벡터로 결합 |
| **버케팅** | 연속 피처를 버킷으로 분류 |
| **원-핫 인코딩** | 범주형 변수의 이진 벡터 표현 |
| **TF-IDF** | 텍스트의 용어 중요도 피처화 |
| **피처 해싱** | 해시 트릭을 사용한 고차원 피처 처리 |
| **SQL 변환** | SQL 쿼리를 통한 변환 |

**핵심 메시지**: 어떤 알고리즘을 사용하든 **피처 엔지니어링은 중요**합니다. 머신러닝은 데이터에서 패턴을 찾게 해주지만, 예측을 올바르게 하려면 데이터셋을 올바르게 구성하고 데이터를 올바르게 변환해야 합니다.
