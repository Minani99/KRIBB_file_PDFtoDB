# 생명공학육성시행계획 PDF → Oracle DB 적재 도구

## 1. 한눈에 보기

이 프로그램은 정부가 해마다 내는 생명공학육성시행계획 PDF를 읽어 사업별 예산·일정·성과·대표성과를 뽑아냅니다.
뽑아낸 사업은 회사 Oracle DB(BICS)에 이미 등록되어 있는 사업과 이름으로 짝을 짓고, 짝이 맞은 사업의 데이터만 BICS_DEV의 하위 테이블 4개(`TB_PLAN_BUDGET`, `TB_PLAN_SCHEDULE`, `TB_PLAN_PERFORMANCE`, `TB_PLAN_ACHIEVEMENTS`)에 넣습니다.
중간 결과는 JSON과 CSV 파일로 남기므로 DB에 넣기 전에 사람이 눈으로 확인할 수 있습니다. 이름이 비슷한 정도로만 짝지어진 사업(추정 매칭)은 바로 넣지 않고 보류해 두며, 사람이 확인한 짝은 대응표 파일에 적어 다음 실행부터 그대로 씁니다(5절). 정규화 중 이상해 보이는 곳은 점검 리포트로 따로 모아 줍니다(10절).
명령 한 줄(`python main.py`)로 실행하거나, 브라우저 화면(Streamlit)에서 파일을 올려 실행합니다.

## 2. 어떤 PDF를 다루나

대상은 「생명공학육성시행계획」 같은 연도별 정부 문서입니다. 문서는 부처별로 세부사업이 있고, 세부사업 아래에 내역사업이 있는 구조입니다.

- 세부사업: 부처 예산 단위의 상위 사업입니다. 예: `바이오·의료기술개발`
- 내역사업: 세부사업 아래의 하위 사업입니다. 이 프로그램이 데이터를 모으는 기본 단위입니다. 예: `신약개발 지원`

내역사업마다 `(1) 사업개요`, `(2) 전년도 추진실적`, `(3) 당해연도 추진계획`이 반복됩니다. 프로그램은 다음과 같은 모양을 기대합니다.

| 찾는 내용 | 문서에서 기대하는 모양 |
|---|---|
| 사업 이름 | 개요 표에 `세부사업명`, `내역사업명` 행(첫 칸이 항목명, 둘째 칸이 값). 표가 없으면 본문의 `세부사업명 ○○○` 형태 |
| 부처명 | 본문의 `『과학기술정보통신부』`처럼 겹낫표 안의 글자 |
| 기관·목표·내용 | 본문의 `○ 주관기관 : …`, `○ 관리기관 : …`, `○ 사업목표 …`, `○ 사업내용 …` |
| 대표성과 | `① 대표성과` 제목 아래 `○`로 시작하는 항목들 |
| 정량 성과 | 특허·논문, 기술이전, 국제협력, 인력양성 표 (마지막 행에 숫자) |
| 일정 | `추진일정 \| 과제명 \| 세부일정` 형태의 표. 첫 열은 `1/4분기`, `연중` 같은 분기 표기 |
| 사업비 | 첫 행에 `2022년 실적`, `2024년 계획`처럼 연도와 실적/계획이 있고, `구분` 열에 정부/민간/지방/기타가 있는 표 |

꼭 지켜야 할 조건이 두 가지 있습니다.

- 파일명에 연도 4자리(20XX)가 있어야 합니다. 예: `2024년도_생명공학육성시행계획.pdf`. 파일명의 연도가 문서 연도가 되고, 성과 연도는 그 전년도(2023), 계획 연도는 그 해(2024)로 처리합니다. 연도가 없으면 실행하는 날의 연도를 쓰고 경고를 남깁니다.
- 글자를 드래그해 복사할 수 있는, 텍스트가 들어 있는 PDF여야 합니다. 스캔한 이미지 PDF는 글자 인식(OCR) 기능이 없어 처리하지 못합니다.

## 3. 전체 흐름

```mermaid
flowchart LR
    A["PDF<br/>input/"] -->|1단계| B["JSON<br/>output/"]
    B -->|2단계| C["CSV<br/>normalized_output_government/"]
    R[("BICS<br/>TB_PLAN_DATA")] -.->|PLAN_ID 찾기| C
    M["대응표<br/>plan_id_mapping.csv"] -.->|먼저 조회| C
    C -->|3단계| D[("BICS_DEV<br/>하위 테이블 4개")]
    R -.->|사업 목록 복사| D
```

| 단계 | 담당 파일 | 입력 | 출력 | 저장 위치 |
|---|---|---|---|---|
| 1. PDF → JSON | `extract_pdf_to_json.py` | PDF | 페이지별 글자와 표 | `output/파일명.json` |
| 2. JSON → CSV | `normalization/` 패키지 | JSON, BICS의 사업 목록, 대응표 | 테이블 모양의 CSV 6개, 매칭 검토 파일(`matching_review.csv`), 점검 리포트 2개(`quality_summary.csv`, `quality_issues.csv`) | `normalized_output_government/*.csv` |
| 3. CSV → DB | `load_oracle_direct.py` | CSV, `matching_review.csv`(보류 대상) | DB 행, 매칭 리포트 | BICS_DEV, `normalized_output_government/matching_reports/` |

`main.py`가 이 세 단계를 순서대로 실행합니다. 중간 결과를 파일로 남기는 이유는 결과가 이상할 때 어느 단계에서 틀어졌는지 눈으로 확인하기 위해서입니다. 글자를 잘못 읽었으면 JSON에서, 표를 잘못 해석했으면 CSV에서 드러납니다.

## 4. 단계별 동작 원리

### 1단계: PDF → JSON (`extract_pdf_to_json.py`)

pdfplumber(PDF에서 글자와 표를 꺼내는 파이썬 라이브러리)로 페이지마다 본문 글자 전체와 표를 꺼냅니다. 그다음 페이지마다 세 가지 일을 합니다.

첫째, 페이지의 종류(category)를 키워드로 정합니다. 아래 순서대로 검사해 먼저 걸린 하나만 붙이고, 아무것도 걸리지 않으면 비워 둡니다.

| 종류 | 이 글자가 하나라도 있으면 |
|---|---|
| `overview` (사업개요) | `(1)`, `사업개요`, `사업목표`, `주관기관` |
| `performance` (추진실적) | `(2)`, `추진실적`, `성과지표`, `특허`, `논문` |
| `plan` (추진계획) | `(3)`, `추진계획`, `일정`, `예산`, `사업비` |

둘째, 이 페이지가 어느 내역사업에 속하는지 찾습니다. 본문의 `내역사업명:` 다음 글자를 먼저 보고(`◦`로 시작해 `기술개발`·`연구개발`·`사업`으로 끝나는 줄도 내역사업명으로 봅니다), 없으면 첫 칸에 `내역사업`이 들어간 표 행의 둘째 칸을 씁니다.

셋째, 표를 다듬습니다. 빈 행을 지우고, 글꼴 문제로 생기는 `(cid:123)` 같은 깨진 글자 코드를 지우고, `정 부`처럼 두 글자 사이에 낀 공백을 없애 `정부`로 만듭니다.

결과 JSON은 다음과 같은 모양입니다(내용은 줄였습니다).

```json
{
  "metadata": {
    "source_file": "2024년도_생명공학육성시행계획.pdf",
    "document_year": 2024,
    "total_pages": 812
  },
  "pages": [
    {
      "page_number": 15,
      "category": "overview",
      "sub_project": "신약개발 지원",
      "full_text": "『과학기술정보통신부』\n(1) 사업개요\n○ 주관기관 : ...",
      "tables": [
        { "table_number": 1, "data": [["세부사업명", "바이오·의료기술개발"], ["내역사업명", "신약개발 지원"]] }
      ]
    }
  ]
}
```

### 2단계: JSON → CSV (`normalization/` 패키지)

이 단계를 코드에서는 정규화라고 부릅니다. 여기서 정규화란 PDF에서 꺼낸 글과 표를 DB 테이블과 같은 행·열 모양으로 정리하는 일을 뜻합니다.

프로그램은 페이지를 앞에서부터 차례로 읽으면서 "지금 어느 내역사업을 읽는 중인지"를 기억합니다. 페이지에서 새 내역사업을 만나면 그 사업의 PLAN_ID(DB에서 사업 하나를 가리키는 고유 번호)를 찾고(5절), 이후 페이지의 표는 다음 내역사업이 나올 때까지 모두 그 사업의 것으로 처리합니다. 새 사업으로 등록하려면 그 페이지에 세부사업명이 있어야 합니다.

PDF 여러 개를 한 번에 돌릴 때는 파일이 바뀔 때마다 "지금 읽는 사업" 기억을 비웁니다. 그래서 두 번째 파일의 표지·목차처럼 첫 사업이 나오기 전 페이지는 앞 파일의 마지막 사업에 붙지 않고 건너뜁니다(점검 리포트의 `PAGES_BEFORE_FIRST_PROJECT`). 이름이 같은 사업이 다시 나오면 같은 사업으로 이어서 담지만, 문서 연도가 다르면(예: 2023년도·2024년도 시행계획) 별개 사업으로 등록합니다.

페이지 종류와 표의 첫 행(헤더)에 따라 다음과 같이 나눠 담습니다.

| 어디서 | 무엇을 | 어떻게 | 결과 CSV |
|---|---|---|---|
| `performance` 페이지 중 첫 행에 `사업비`가 있거나 `구분`·`실적`·`계획`이 모두 있는 표, `plan` 페이지 중 첫 행에 `예산`이나 `사업비`가 있는 표 | 사업비 | 연도·실적/계획마다 한 행. `구분` 열의 정부/민간/지방/기타를 각 금액 컬럼에 더하고 소계·합계·총계 행은 뺌. 금액은 표에 적힌 단위 그대로 | `TB_PLAN_BUDGET.csv` |
| `plan` 페이지 중 첫 행에 `일정`·`분기`·`추진`이 있는 표 | 일정 | 세부일정에 `'24.1월~3월`, `1월~3월` 같은 월 표기가 있으면 그 기간을 쓰고, 없으면 `1/4분기`, `1/4분기~2/4분기`, `연중` 같은 분기 표기로 시작일·종료일 계산. `연중`은 분기 4개 행. 어느 표기도 없으면 그 해 1월 1일~12월 31일 | `TB_PLAN_SCHEDULE.csv` |
| `performance` 페이지의 그 밖의 표 | 정량 성과 | 표 종류를 첫 행으로 구분하고 마지막 행의 숫자를 열 순서대로 읽어 0보다 큰 값만 한 행씩 저장(아래 참고). 연도는 전년도 | `TB_PLAN_PERFORMANCE.csv` |
| `performance` 페이지 본문의 `추진실적`·`주요성과` 아래 글머리 항목 | 정성 실적 | 글자 그대로 저장(`PERFORMANCE_TYPE`=`정성적실적`). 같은 페이지에서 같은 줄은 한 번만. 연도는 문서 연도 | `TB_PLAN_PERFORMANCE.csv` |
| 모든 페이지 본문의 `① 대표성과` 아래 `○` 항목 | 대표성과 | 항목마다 한 행. 앞의 `○` 기호는 떼고, 10자 이하 항목은 버림. 순서 번호는 실제로 담긴 순서대로 1, 2, 3…. 연도는 전년도 | `TB_PLAN_ACHIEVEMENTS.csv` |
| `overview` 페이지 | 사업 기본정보 | 부처명(『 』 안), 주관기관, 관리기관, 사업목표, 사업내용, 대표분야와 비중 등 | `TB_PLAN_DATA.csv` |

정량 성과 표는 다음 네 가지를 알아봅니다.

- 특허·논문: 첫 행에 `특허성과`와 `논문성과`가 함께 있고 4행 이상인 표. 특허 국내출원/국내등록/국외출원/국외등록(건), 논문 IF20이상/IF10이상/SCIE/비SCIE(편)
- 기술이전: 첫 행에 `기술이전` 또는 `기술료`. 기술지도·기술이전(건), 기술료(백만원)
- 국제협력: 첫 행에 `국제협력` 또는 `해외연구자`. 해외연구자유치·국내연구자파견(명), 국제학술회의개최(건)
- 인력양성: 첫 행에 `학위배출` 또는 `박사`. 박사배출·석사배출·연구과제참여인력(명)

마지막으로 사업마다 예산·일정을 모아 `TB_PLAN_DATA.csv`의 요약 칸을 채웁니다. 총 연구비(모든 연도 합계), 당해연도 연구비, 실적·계획 비용, 연구기간(예산 표의 첫 연도~마지막 연도), 사업 시작일·종료일(일정의 가장 이른 날~가장 늦은 날)입니다. `raw_data.csv`에는 처리한 페이지와 표의 원본을 그대로 남겨 대조용으로 씁니다.

끝으로 사업별 매칭 상태와 적재 여부를 `matching_review.csv`(5절)에, 정규화 중 이상해 보인 곳을 `quality_summary.csv`·`quality_issues.csv`(10절)에 씁니다. 이 세 파일은 DB에 넣지 않는 확인용이며, 0건이어도 헤더만 있는 파일로 매번 새로 씁니다.

### 3단계: CSV → DB (`load_oracle_direct.py`)

6절에서 설명합니다.

## 5. PLAN_ID 매칭

PDF에는 사업 번호가 없고 사업 이름만 있습니다. 반면 DB(BICS)의 `TB_PLAN_DATA`에는 사업 목록과 PLAN_ID가 이미 들어 있습니다. 하위 테이블의 행은 반드시 PLAN_ID를 달고 있어야 하므로, PDF의 `(연도, 세부사업명, 내역사업명)`으로 같은 연도의 DB 사업(`DELETE_YN = 'N'`인 것) 중에서 짝을 찾습니다. 비교할 때 DB의 `BIZ_NM`을 세부사업명, `DETAIL_BIZ_NM`을 내역사업명으로 봅니다.

매칭은 2단계(JSON → CSV)에서 합니다. 먼저 사람이 확인해 둔 대응표(`plan_id_mapping.csv`)를 보고, 없으면 BICS에 읽기 전용으로 접속해 읽어 둔 사업 목록과 비교합니다. 위 단계부터 차례로 시도하고, 맞는 것이 나오면 거기서 멈춥니다.

| 단계 | 조건 | 점수 | 로그·검토 파일 표기 | 상태 |
|---|---|---|---|---|
| ⓪ | 대응표에 같은 `(연도, 세부사업명, 내역사업명)` 행이 있음(이름은 ②처럼 정리해서 비교) | 100 | `대응표` | 확정 |
| ① | 세부사업명과 내역사업명이 글자 그대로(앞뒤 공백만 무시) 일치 | 100 | `완전일치` | 확정 |
| ② | 괄호, 가운뎃점(`·`), 슬래시, 하이픈, 따옴표, 공백을 없앤 뒤 일치 | 99 | `정규화일치` | 확정 |
| ③ | 세부사업명과 내역사업명이 서로 바뀐 채 일치 | 98 | `교차일치` | 확정 |
| ③ | 내역사업명만 일치 | 95 | `DETAIL일치` | 추정 |
| ③ | (PDF 쪽 내역사업명이 비었을 때) 세부사업명만 일치 | 93 | `BIZ일치` | 추정 |
| ④ | 글자 유사도(fuzzywuzzy, 0~100점) 기준 두 이름 모두 80점 이상이면 두 점수의 평균 | 80~100 | `유사도(BIZ:…+DETAIL:…)=…` | 추정 |
| ④ | 또는 내역사업명만 90점 이상이면 그 점수 | 90~100 | `DETAIL고유사도(…)` | 추정 |

③은 같은 연도의 DB 사업을 DB에서 읽은 순서대로 보면서 세 조건 중 하나라도 맞는 첫 사업을 고릅니다. ④는 같은 연도의 모든 사업과 비교해 점수가 가장 높은 사업을 고릅니다. 실행 로그에는 확정이면 `[OK]`, 추정이면 `[PARTIAL]` 줄이 나오고, 2단계 끝에 사유별 건수와 확정·추정·미매칭 건수가 요약됩니다.

대응표 행은 다음 경우 경고만 남기고 쓰지 않습니다(①부터 진행). DB 사업 목록을 읽은 상태에서 그 PLAN_ID가 목록에 없을 때, 또는 DB에는 다른 연도 사업으로 등록되어 있을 때(`DB에는 2023년 사업으로 등록되어 있어 …`)입니다. `--skip-db`처럼 DB 목록이 없으면 대응표를 그대로 믿으므로, DB 없이 돌려도 대응표에 있는 사업은 실제 PLAN_ID를 받습니다.

어디에도 걸리지 않으면 `TEMP_2024_0003` 같은 임시 ID(`TEMP_연도_순번`)를 붙이고, 이 사업의 데이터는 DB에 넣지 않습니다(상태 `미매칭`). 대개 그해 새로 생긴 사업이거나 PDF와 DB의 이름이 많이 다른 경우입니다. `matching_review.csv`에서 확인한 뒤 BICS에 사업을 등록하거나, 맞는 PLAN_ID를 알면 대응표에 적고 다시 실행하면 됩니다.

### 확정과 추정

- 확정: 두 이름이 모두 맞은 경우와 대응표로 맞은 경우입니다. 그대로 적재합니다.
- 추정: 한쪽 이름만 맞았거나 비슷한 정도인 경우입니다. 같은 연도에 같은 내역사업명이 여러 세부사업 아래 있으면 `DETAIL일치`가 엉뚱한 사업에 붙을 수 있고, 유사도는 `1단계`와 `2단계`처럼 숫자만 다른 별개 사업을 고를 수 있습니다. 그래서 추정 매칭 사업은 기본적으로 DB에 넣지 않고 보류합니다.
- 같은 PLAN_ID에 추정이 섞이면 함께 보류합니다. DB 하위 테이블의 행에는 PLAN_ID만 있고 "PDF의 어느 사업에서 왔는지"는 남지 않습니다. 확정 사업 A와 추정 사업 B가 같은 PLAN_ID를 받으면 두 사업의 예산·일정이 한 PLAN_ID 아래 섞여 나중에 가려낼 수 없으므로, B를 확인하기 전까지 그 PLAN_ID 전체를 넣지 않습니다.

한 PLAN_ID가 두 사업 이상에 배정되면 `같은 PLAN_ID …가 사업 N건에 배정됨` 경고가 나오고 점검 리포트에 `DUPLICATE_PLAN_ID`로 남습니다. 또 현재 흐름에서는 PDF에 내역사업명이 없으면 세부사업명을 내역사업명 자리에도 넣기 때문에 `BIZ일치`는 사실상 쓰이지 않습니다.

`normalized_output_government/matching_review.csv`는 사업 1건당 1행이며, 사람이 먼저 볼 것부터 보류 → 제외 → 적재 순으로 정렬됩니다.

| 컬럼 | 뜻 |
|---|---|
| `YEAR`, `BIZ_NM`, `DETAIL_BIZ_NM` | 문서 연도와 PDF에서 읽힌 세부사업명·내역사업명(매칭에 쓴 값 그대로) |
| `PLAN_ID` | 받은 PLAN_ID(미매칭이면 `TEMP_…`) |
| `NOTE` | 빈칸. 대응표에 옮길 때 메모를 적는 칸 |
| `MATCH_STATUS`, `MATCH_SCORE`, `MATCH_REASON` | 확정/추정/미매칭, 점수, 위 표의 표기 |
| `DB_BIZ_NM`, `DB_DETAIL_BIZ_NM` | 짝지어진 DB 사업의 이름(눈으로 비교용). DB 목록 없이 대응표로 맞았으면 빈칸 |
| `LOAD` | `적재` / `보류(추정 매칭)` / `보류(같은 PLAN_ID에 추정 매칭 섞임)` / `제외(미매칭)` |

앞 5개 컬럼(`YEAR`~`NOTE`)은 대응표와 순서·뜻이 같아서, 행을 그대로 복사해 대응표에 붙일 수 있습니다.

### 추정 매칭을 확인하는 절차

1. DB 접속을 켜고 실행합니다(`python main.py`). `--skip-db`에서는 DB 목록이 없어 추정 매칭이 생기지 않습니다.
2. `normalized_output_government/matching_review.csv`를 엽니다. 위쪽의 `LOAD`가 `보류`인 행에서 PDF 이름(`BIZ_NM`, `DETAIL_BIZ_NM`)과 DB 이름(`DB_BIZ_NM`, `DB_DETAIL_BIZ_NM`)이 같은 사업인지 비교합니다. 다음 실행이 시작되면 이 파일은 지워지고 새로 만들어지므로, 확인은 다시 실행하기 전에 합니다.
3. 맞는 짝을 대응표 `plan_id_mapping.csv`(저장소 맨 위 폴더)에 추가합니다. 방법은 둘 중 하나입니다.
   - 복사·붙여넣기: 그 행의 앞 5칸(`YEAR`~`NOTE`)을 대응표 끝에 붙입니다. 뒤 칸이 같이 붙어도 읽을 때 무시합니다. 짝은 틀렸지만 맞는 PLAN_ID를 알고 있으면, 붙인 뒤 `PLAN_ID` 칸만 고칩니다.
   - 도구 사용(추정 행만 대상, 미매칭 `TEMP_` 행은 제외):

     ```powershell
     # 추정 행을 번호와 함께 보기만 함(아무것도 쓰지 않음)
     python -m normalization.mapping confirm normalized_output_government\matching_review.csv
     # 이 PLAN_ID의 추정 행만 대응표에 추가
     python -m normalization.mapping confirm normalized_output_government\matching_review.csv --plan-id 2024015 2024031
     # 추정 행 전부 추가(모두 확인했을 때만)
     python -m normalization.mapping confirm normalized_output_government\matching_review.csv --all
     ```

     이미 대응표에 있는 사업은 건너뛰고, 대응표의 인코딩과 기존 내용은 그대로 둔 채 끝에 덧붙입니다. `NOTE`에는 `검토 확인 (원래 DETAIL일치 95점)`처럼 원래 사유가 적힙니다. 다른 대응표에 넣으려면 `--mapping 파일.csv`를 붙입니다.
4. 다시 실행합니다. 대응표에 넣은 사업은 `대응표`·확정이 되어 적재됩니다.
5. 확인할 시간이 없고 예전처럼 모두 넣어야 하면 `--include-tentative`(화면에서는 "추정 매칭도 적재")를 씁니다. 이 경우 틀린 사업에 데이터가 들어갈 수 있습니다.

대응표는 확인 결과를 쌓아 가는 파일이므로 저장소에 커밋해 둡니다. 한 번 넣은 짝은 같은 연도 문서를 다시 돌릴 때마다 그대로 쓰입니다. 연도도 비교하므로 새 연도 문서의 사업은 그 연도 행이 따로 있어야 합니다. 기본 위치는 저장소 맨 위의 `plan_id_mapping.csv`이고, `--mapping` 옵션이나 환경변수 `PLAN_ID_MAPPING_FILE`로 바꿀 수 있습니다.

엑셀로 고칠 때는 "CSV UTF-8(쉼표로 분리)"로 저장하십시오. 일반 "CSV"(한글 Windows에서는 cp949)로 저장해도 읽지만, cp949에 없는 글자(예: `∙`)는 `?`로 바뀌어 이름이 맞지 않게 됩니다. 연도가 숫자가 아니거나 PLAN_ID가 빈 행은 경고 후 건너뛰고, 같은 사업에 PLAN_ID가 다른 행이 두 개 있으면 앞 행을 씁니다.

## 6. DB에 무엇이 어떻게 들어가나

DB 계정은 두 개를 씁니다.

- BICS(읽기용): 조회만 합니다. 매칭에 쓸 사업 목록을 읽고, BICS_DEV로 복사할 사업 목록의 원본으로 씁니다.
- BICS_DEV(쓰기용): 실제로 데이터를 넣는 곳입니다.

적재는 다음 순서로 진행합니다.

1. `normalized_output_government/matching_review.csv`를 읽어 `LOAD`가 `보류`인 PLAN_ID를 모읍니다(5절). `--include-tentative`면 읽지 않고 보류 없이 진행합니다.
2. BICS의 `TB_PLAN_DATA`(`DELETE_YN = 'N'`) 중 BICS_DEV에 없는 PLAN_ID의 사업만 복사합니다(보류 PLAN_ID는 복사하지 않음). 하위 테이블이 FK(외래 키: 하위 테이블의 PLAN_ID는 반드시 `TB_PLAN_DATA`에 있는 값이어야 한다는 DB 규칙)로 이 테이블을 참조하기 때문입니다. 복사가 실패해도 오류 로그만 남기고 다음 순서로 넘어갑니다.
3. 매칭 리포트를 씁니다. `normalized_output_government/matching_reports/matching_report.csv`(PLAN_ID가 있는 사업)와 `unmatched_records.csv`(`TEMP_` 사업)입니다. 확정·추정 구분과 사업별 적재 여부는 `matching_review.csv`에 있습니다.
4. 하위 테이블 4개에 INSERT합니다. 테이블마다 따로 커밋합니다.

| 테이블 | 내용 | ID 형식 | 들어가는 컬럼 |
|---|---|---|---|
| `TB_PLAN_BUDGET` | 연도별 사업비 | `BUD_연도_일련번호` | `BUDGET_ID`, `PLAN_ID`, `BUDGET_YEAR`, `CATEGORY`(실적/계획), `TOTAL_AMOUNT`, `GOV_AMOUNT`, `PRIVATE_AMOUNT`, `LOCAL_AMOUNT`, `ETC_AMOUNT` |
| `TB_PLAN_SCHEDULE` | 추진 일정 | `SCH_연도_일련번호` | `SCHEDULE_ID`, `PLAN_ID`, `SCHEDULE_YEAR`, `QUARTER`, `TASK_NAME`, `TASK_CONTENT`, `START_DATE`, `END_DATE` |
| `TB_PLAN_PERFORMANCE` | 정량·정성 성과 | `PRF_연도_일련번호` | `PERFORMANCE_ID`, `PLAN_ID`, `PERFORMANCE_YEAR`, `PERFORMANCE_TYPE`, `CATEGORY`, `VALUE`, `UNIT`, `ORIGINAL_TEXT` |
| `TB_PLAN_ACHIEVEMENTS` | 대표성과 | `ACH_연도_일련번호` | `ACHIEVEMENT_ID`, `PLAN_ID`, `ACHIEVEMENT_YEAR`, `ACHIEVEMENT_ORDER`, `DESCRIPTION` |

ID의 연도는 그 행의 연도 컬럼 값이고, 일련번호는 6자리입니다(예: `BUD_2024_000001`). ID와 PLAN_ID는 `CHAR(30)` 컬럼에 맞춰 뒤를 공백으로 채워 넣습니다.

적재 규칙은 다음과 같습니다.

- PLAN_ID가 비었거나 `TEMP_`로 시작하는 행은 넣지 않습니다. 연도 칸이 숫자가 아닌 행도 뺍니다.
- 보류 PLAN_ID의 행은 넣지 않습니다. 건너뛴 건수는 로그의 `추정보류`, 적재 통계의 `skipped_tentative`(화면 "DB 통계" 탭의 "보류(추정 매칭)")에 나옵니다. `--include-tentative`면 넣습니다.
- `matching_review.csv`가 없으면(이 기능이 생기기 전에 만든 CSV) 경고 한 줄을 남기고 예전처럼 보류 없이 넣습니다.
- `matching_review.csv`가 있는데 읽을 수 없거나 `PLAN_ID`·`LOAD` 컬럼이 없으면 아무것도 넣지 않고 멈춥니다(사업 복사도 하지 않음). 오류 메시지에 할 일(정규화를 다시 실행하거나 `--include-tentative` 사용)이 나오고, `main.py`는 DB 적재 실패로 끝나며(종료 코드 1) 화면에는 "DB 적재 실패"로 표시됩니다. 엑셀로 열어 cp949로 저장한 파일은 정상으로 읽습니다.
- 그 테이블에 같은 PLAN_ID의 행이 이미 있으면 그 사업의 행은 건너뜁니다. 그래서 같은 PDF를 두 번 돌려도 중복이 생기지 않습니다. `--replace`를 주면 그 사업의 기존 행을 지우고 다시 넣습니다.
- ID 일련번호는 테이블에 이미 있는 가장 큰 번호 다음부터 매깁니다.
- 일부 행의 INSERT가 실패해도 나머지는 들어갑니다. 실패 건수와 오류 메시지 앞 5건이 경고로 출력됩니다.
- `TB_PLAN_DATA.csv`와 `raw_data.csv`는 DB에 넣지 않습니다. 확인용입니다.
- 하위 테이블 4개는 BICS_DEV에 미리 만들어져 있어야 합니다. 이 저장소에는 테이블을 만드는 DDL(테이블 생성 SQL)이 없습니다.

## 7. 예시로 따라가기

아래 이름·숫자·ID는 설명을 위한 가상의 값입니다.

파일 `2024년도_생명공학육성시행계획.pdf`에 세부사업 `바이오·의료기술개발`, 내역사업 `신약개발 지원`이 있고, 사업비 표는 추진실적(`performance`) 페이지에, 일정 표는 추진계획(`plan`) 페이지에 다음과 같이 있다고 하겠습니다. 추진실적 페이지에서는 첫 행에 `구분`·`실적`·`계획`이 모두 있으면 사업비 표로 읽습니다.

```text
구분 | 2022년 실적 | 2023년 실적 | 2024년 계획
정부 |      1,000 |      1,200 |       1,500
민간 |        100 |        120 |         150

추진일정 | 과제명            | 세부일정
1/4분기  | 과제 공고 및 선정 | '24.1월~3월
```

1단계 JSON에는 개요 페이지가 `"sub_project": "신약개발 지원"`, 표 `["세부사업명", "바이오·의료기술개발"]`, `["내역사업명", "신약개발 지원"]`로 기록됩니다.

2단계에서 `(2024, 바이오·의료기술개발, 신약개발 지원)`으로 BICS를 찾아 PLAN_ID `2024015`를 얻었다고 하면, CSV에는 다음 행이 생깁니다.

```text
TB_PLAN_BUDGET.csv
PLAN_ID  BUDGET_YEAR CATEGORY TOTAL_AMOUNT GOV_AMOUNT PRIVATE_AMOUNT
2024015  2022        실적     1100.0       1000.0     100.0
2024015  2023        실적     1320.0       1200.0     120.0
2024015  2024        계획     1650.0       1500.0     150.0

TB_PLAN_SCHEDULE.csv
PLAN_ID  SCHEDULE_YEAR QUARTER  TASK_CONTENT                       START_DATE  END_DATE
2024015  2024          1월~3월  과제 공고 및 선정 '24.1월~3월       2024-01-01  2024-03-31
```

일정은 세부일정의 `'24.1월~3월`을 읽어 2024-01-01~2024-03-31이 됩니다. 세부일정이 비어 있었다면 `1/4분기`를 보고 같은 기간을 계산합니다. `TASK_CONTENT`에는 과제명과 세부일정이 줄바꿈으로 이어 붙고, `TASK_NAME`은 과제명이 `•` 글머리로 나뉘어 있을 때만 채워집니다. `TB_PLAN_DATA.csv`에는 총 연구비 `4,070`, 당해연도 연구비 `1,650`, 연구기간 `2022~2024`가 채워집니다.

3단계에서 BICS_DEV에는 `TB_PLAN_BUDGET` 3행(`BUD_2022_…`, `BUD_2023_…`, `BUD_2024_…`)과 `TB_PLAN_SCHEDULE` 1행이 PLAN_ID `2024015`로 들어갑니다. 매칭에 실패했다면 PLAN_ID가 `TEMP_2024_0001`처럼 되고 DB에는 아무것도 들어가지 않습니다.

## 8. 설치와 설정

Python 3.11 이상이 필요합니다. PowerShell에서 저장소 폴더로 이동한 뒤 실행합니다.

```powershell
python -m venv .venv            # 가상환경(선택)
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

DB 접속 정보는 `.env` 파일에 적습니다.

```powershell
Copy-Item .env.example .env     # bash: cp .env.example .env
notepad .env
```

`ORACLE_READ_PASSWORD`(BICS)와 `ORACLE_WRITE_PASSWORD`(BICS_DEV)에 실제 비밀번호를 넣습니다. `ORACLE_HOST`, `ORACLE_PORT`, `ORACLE_SID`, `ORACLE_READ_USER`, `ORACLE_WRITE_USER`는 비워 두면 `config.py`의 기본값을 씁니다. `.env`는 `.gitignore`에 들어 있어 git에 올라가지 않습니다.

비밀번호 두 개 중 하나라도 비어 있으면 DB 단계 없이 CSV까지만 만들고 안내 메시지를 출력합니다.

## 9. 실행 방법

PDF를 `input` 폴더에 넣고 실행합니다.

```powershell
Copy-Item "D:\자료\2024년도_생명공학육성시행계획.pdf" input\
python main.py
```

| 옵션 | 뜻 |
|---|---|
| (파일 경로) | `python main.py "D:\자료\2024년도_생명공학육성시행계획.pdf"`처럼 특정 파일만 처리. 여러 개 가능. 없는 파일은 경고 후 건너뜀 |
| `--skip-db` | DB에 접속하지 않고 CSV까지만 만듦 |
| `--workers N` | PDF 페이지를 N개 프로세스로 나눠 읽음(기본 1). 20쪽 미만이면 무시 |
| `--replace` | 이미 적재된 사업의 하위 데이터를 지우고 다시 넣음 |
| `--include-tentative` | 추정 매칭 사업도 적재(기본은 보류하고 `matching_review.csv`에 표시) |
| `--mapping 파일` | 대응표 CSV를 지정(기본: 저장소 맨 위의 `plan_id_mapping.csv`) |

대응표 기본 위치는 환경변수 `PLAN_ID_MAPPING_FILE`(`.env`에 적어도 됨)로도 바꿀 수 있습니다. 적재만 따로 할 때는 `python load_oracle_direct.py [--replace] [--include-tentative]`를 씁니다.

실행하면 맨 먼저 `output/*.json`과 `normalized_output_government/*.csv`(검토 파일·점검 리포트 포함)의 이전 결과를 지웁니다. 남겨 둘 파일이 있으면 미리 다른 곳에 복사하십시오. 대응표는 이 폴더 밖에 있으므로 지워지지 않습니다.

처음에는 `python main.py --skip-db`로 CSV를 만들어 예산·일정·성과가 제대로 뽑혔는지 확인한 뒤 적재하는 순서를 권합니다. 다만 `--skip-db`에서는 DB에 접속하지 않으므로 대응표에 있는 사업 말고는 모든 PLAN_ID가 `TEMP_`로 나옵니다. 매칭 결과(확정·추정)는 DB 접속을 켜고 실행해야 볼 수 있습니다.

종료 코드는 정상이면 0, PDF가 없거나 모두 실패했을 때, 정규화 실패, DB 적재 실패 때는 1입니다.

화면으로 쓰려면 다음을 실행하고 브라우저에서 `http://localhost:8501`을 엽니다.

```powershell
streamlit run streamlit_app.py
```

PDF를 올리고 "전체 파이프라인 실행"을 누르면 세 단계가 실행되고, "CSV 데이터" 탭에서 결과를 보고 내려받을 수 있습니다. 사이드바의 "Oracle DB 적재" 체크를 끄면 CSV까지만 만들고, "이미 적재된 사업 데이터 교체"를 켜면 `--replace`와, "추정 매칭도 적재"(기본 꺼짐)를 켜면 `--include-tentative`와 같습니다. 정규화가 끝나면 확정·추정·미매칭 건수와 점검 필요 건수가 표시되고, "처리 결과" 탭에 매칭 검토 대상 표(`LOAD`가 적재가 아닌 행)와 점검 리포트 표(심각도로 거르기, 처음에는 오류·확인만)가 나옵니다. "DB 통계" 탭에는 "보류(추정 매칭)" 건수가 추가되었습니다. 화면은 항상 기본 대응표(`plan_id_mapping.csv` 또는 `PLAN_ID_MAPPING_FILE`)를 씁니다. "BICS_DEV 하위테이블 초기화" 버튼은 바로 위의 확인 체크박스를 켠 뒤에만 눌리며, 하위 테이블 4개의 데이터를 모두 지웁니다. 화면 실행에는 `--workers` 설정이 없어 항상 순차로 읽습니다.

## 10. 결과 확인

실행이 끝나면 로그 끝에 요약이 나옵니다(숫자는 예시).

```text
PDF 처리: 1/1 성공
총 레코드: 1,234건
DB 적재: ✅ 적재 980건 / 건너뜀 254건 (추정 매칭 보류 120건) / 실패 0건
PLAN_ID 매칭: 확정 25건 / 추정 3건 / 미매칭 2건
   ⏸️ 추정 3건은 적재 보류 → matching_review.csv 확인 (맞으면 대응표에 추가: python -m normalization.mapping confirm ...)
점검 필요 5건 (오류 0, 확인 5) → ...\normalized_output_government\quality_issues.csv
소요 시간: 42.3초
```

`normalized_output_government/`에는 다음 파일이 생깁니다.

| 파일 | 내용 | 언제 새로 쓰나 |
|---|---|---|
| `TB_PLAN_*.csv` 5개 | DB 테이블 모양의 결과(`TB_PLAN_DATA`는 확인용, 나머지 4개를 적재) | 2단계마다 |
| `raw_data.csv` | 처리한 페이지·표 원본(대조용) | 2단계마다 |
| `matching_review.csv` | 사업별 매칭 상태와 적재/보류/제외(5절) | 2단계마다 |
| `quality_summary.csv`, `quality_issues.csv` | 점검 리포트(아래) | 2단계마다 |
| `matching_reports/matching_report.csv`, `unmatched_records.csv` | PLAN_ID가 있는 사업 / `TEMP_` 사업 목록 | 3단계(DB 적재)를 실행할 때만. `--skip-db`로 실행한 뒤 남아 있으면 이전 실행의 것 |

### 점검 리포트

정규화 중에 "사람이 한 번 봐야 할 것 같은 곳"을 모아 둔 파일 두 개입니다. 결과가 이상해 보일 때나 새 연도 PDF를 처음 돌렸을 때 먼저 봅니다.

- `quality_summary.csv`: 사업 1건당 1행. 문서 이름(`DOCUMENT`), 그 사업으로 처리된 페이지 범위(`PAGES`, 예: `12-15, 20`), 그 사업이 직접 만든 예산·일정·성과·대표성과 행 수(`BUDGET_ROWS` 등), 문제 수(`ISSUES`). 행 수는 사업별로 셉니다. 같은 PLAN_ID를 여러 사업이 받았으면 CSV의 PLAN_ID별 건수와 다를 수 있습니다.
- `quality_issues.csv`: 문제 1건당 1행. `SEVERITY`, `CODE`, `DOCUMENT`, `PAGE`, `TABLE_INDEX`(그 페이지에서 몇 번째 표인지, 0부터), `PLAN_ID`, `BIZ_NM`, `MESSAGE`. 심각도 → 문서 → 페이지 순으로 정렬됩니다.

심각도는 세 단계입니다. `오류`는 데이터가 빠졌거나 틀린 것이 거의 확실한 경우, `확인`은 사람이 원문과 대조해 봐야 하는 경우, `참고`는 대개 정상이지만 알아 두면 좋은 경우입니다.

| 심각도 | 코드 | 뜻 | 무엇을 하면 되나 |
|---|---|---|---|
| 오류 | `PAGE_ERROR` | 처리 중 오류가 나서 그 페이지를 건너뜀 | 로그의 `[PAGE ERROR]` 메시지와 `output/*.json`의 그 페이지 확인 |
| 오류 | `NO_YEAR` | 문서 연도를 알 수 없음(문서당 1건). 실적 연도가 `-1` 같은 값으로 기록됨 | 파일명에 20XX를 넣거나 JSON `metadata.document_year` 확인 후 다시 실행 |
| 확인 | `NO_BUDGET` / `NO_SCHEDULE` / `NO_PERFORMANCE` | 그 사업의 예산 / 일정 / 성과 행이 0건 | 원문에 원래 없는지, 표를 못 읽었는지 `PAGES`의 페이지를 JSON에서 확인 |
| 확인 | `NO_OVERVIEW` | 개요 페이지를 한 번도 거치지 않은 사업 | 부처·기관·목표 칸이 비었을 수 있음. 개요 페이지의 `category` 확인 |
| 확인 | `TABLE_UNREAD` | 표 첫 행으로 보면 예산/일정/성과 표인데 읽지 않았거나 다른 종류로 읽음(예: 개요 페이지의 사업비 표, `plan` 페이지의 성과 표) | 메시지의 첫 행 글자와 페이지 종류 확인. 데이터가 빠졌으면 원문과 대조 |
| 확인 / 참고 | `TABLE_EMPTY` | 예산·일정·성과 표로 읽었는데 0건. 첫 행 글자로도 그 종류로 보이면 `확인`, `performance` 페이지라서 성과 표로 본 것뿐이면 `참고` | 값이 정말 비었는지, 표 모양이 예상(4절)과 다른지 확인 |
| 확인 | `PAGE_UNCLASSIFIED` | 사업을 읽는 중인데 페이지 종류가 없어 그 페이지의 표를 읽지 않음(표가 있을 때만) | 그 페이지에 필요한 표가 있었는지 확인 |
| 확인 | `DUPLICATE_PLAN_ID` | 같은 PLAN_ID가 여러 사업에 배정됨(사업마다 1행) | `matching_review.csv`에서 어느 쪽이 맞는지 확인 |
| 확인 | `MATCH_TENTATIVE` | 추정 매칭(적재 보류됨) | 5절 "추정 매칭을 확인하는 절차" |
| 참고 | `MATCH_NONE` | 미매칭(`TEMP_`). DB 목록을 읽었을 때만 기록 | 신규 사업이면 BICS에 등록, 아니면 대응표에 추가 |
| 참고 | `PAGES_BEFORE_FIRST_PROJECT` | 문서에서 첫 사업이 나오기 전이라 건너뛴 페이지(문서당 1행, 범위로 표시) | 표지·목차면 정상. 사업 페이지가 섞여 있으면 사업명을 못 읽은 것 |

`TABLE_UNREAD`가 표 종류를 짐작하는 기준은 첫 행 글자입니다. 예산은 `사업비`·`예산` 또는 `구분`·`실적`·`계획`이 모두 있을 때, 일정은 `일정`·`분기`, 성과는 `특허`·`논문`·`기술이전`·`기술료`·`국제협력`·`해외연구자`·`학위`·`박사`입니다. 실제 분류(4절)는 `추진`도 일정으로 보지만, `추진실적`·`추진계획` 같은 말이 다른 표에도 흔해 여기서는 일부러 뺐습니다.

이 목록이 0건이라고 결과가 맞다는 뜻은 아닙니다. 점검 리포트는 "빠졌거나 이상해 보이는 곳"만 찾고, 읽힌 숫자나 글자가 원문과 같은지는 보지 않습니다. 값이 맞는지는 원문과 대조하거나 골든 테스트(15절)로 확인합니다.

적재 후 BICS_DEV에서 다음과 같이 확인할 수 있습니다. PLAN_ID는 `CHAR(30)`이라 뒤에 공백이 있으므로 `RTRIM`으로 비교합니다.

```sql
-- 테이블별 건수
SELECT 'BUDGET' AS TBL, COUNT(*) AS CNT FROM TB_PLAN_BUDGET
UNION ALL SELECT 'SCHEDULE', COUNT(*) FROM TB_PLAN_SCHEDULE
UNION ALL SELECT 'PERFORMANCE', COUNT(*) FROM TB_PLAN_PERFORMANCE
UNION ALL SELECT 'ACHIEVEMENTS', COUNT(*) FROM TB_PLAN_ACHIEVEMENTS;

-- 특정 사업의 예산
SELECT BUDGET_YEAR, CATEGORY, GOV_AMOUNT, PRIVATE_AMOUNT, TOTAL_AMOUNT
FROM TB_PLAN_BUDGET
WHERE RTRIM(PLAN_ID) = '2024015'
ORDER BY BUDGET_YEAR;

-- 연도별 일정 건수
SELECT SCHEDULE_YEAR, COUNT(*) FROM TB_PLAN_SCHEDULE GROUP BY SCHEDULE_YEAR ORDER BY 1;
```

## 11. 성능

시간이 드는 곳은 PDF 읽기(대부분), 사업명 매칭, 나머지(거의 0) 순입니다.

아래 값은 리팩터링 때 합성 PDF로 잰 것입니다. 실제 정부 PDF는 페이지마다 표와 글자가 더 많아 절대 시간은 달라집니다.

| 측정 | 결과 |
|---|---|
| 표가 많은 400쪽 PDF → JSON | 순차 6.7초, `--workers 4`에서 4.6초 |
| 페이지가 가벼운 300쪽 PDF → JSON | 2.6초. 병렬로 해도 빨라지지 않음(프로세스를 띄우는 비용 때문) |
| 매칭: DB 사업 3,000건 기준으로 1,000건 | 약 2초 |

매칭에서 ①·②는 미리 만들어 둔 색인에서 바로 찾으므로 거의 시간이 들지 않고, ④의 유사도 계산만 같은 연도의 사업 전체와 비교합니다. 수백 쪽 이상이고 느리다고 느껴지면 `--workers 4`부터 시도해 보십시오.

## 12. 프로젝트 구조

```text
main.py                            세 단계를 순서대로 실행하는 명령줄 프로그램
streamlit_app.py                   브라우저 화면(업로드, 실행, CSV 확인, DB 통계)
config.py                          폴더 경로와 DB 접속 설정(.env를 읽음)
.env.example                       .env 견본
extract_pdf_to_json.py             1단계: PDF → JSON
normalization/                     2단계: JSON → CSV (아래 모듈별 설명)
normalize_government_standard.py   예전 이름으로 import·단독 실행하기 위한 얇은 호환용 모듈(실제 코드는 normalization/)
plan_id_mapping.csv                대응표(사람이 확인한 PDF 사업명 ↔ PLAN_ID 짝). 커밋해 쌓아 감
load_oracle_direct.py              3단계: CSV → BICS_DEV 하위 테이블
oracle_db_manager.py               Oracle 접속·종료를 감싼 도구
load_all_csv_to_db.py              테이블을 DROP하고 다시 만드는 구버전 보조 스크립트. 평소에는 사용하지 않음
requirements.txt                   필요한 파이썬 패키지 목록
tests/                             자동 테스트(DB 불필요)
  golden/                          골든 테스트 케이스(입력 JSON과 정답 CSV)와 만드는 방법(README.md)
tools/                             개발 보조: make_golden.py(골든 케이스 만들기), golden_case.py(실행·비교)
input/                             PDF를 넣는 곳
output/                            1단계 결과 JSON
normalized_output_government/      2단계 결과 CSV
  matching_reports/                매칭 리포트(3단계에서 작성)
```

2단계를 고칠 때는 `normalization/`에서 다음 파일을 찾으면 됩니다.

| 파일 | 하는 일 |
|---|---|
| `text_utils.py` | 특수문자 정리, 매칭용 이름 정리, 『부처명』 추출, 사람이 고치는 CSV 읽기(utf-8-sig → cp949) |
| `matching.py` | PDF 사업명 ↔ DB 사업(PLAN_ID) 매칭 규칙, 확정/추정/미매칭 상태 |
| `mapping.py` | 대응표 읽기, `python -m normalization.mapping confirm` 도구 |
| `review.py` | `matching_review.csv` 작성, 적재/보류/제외 판정, 보류 PLAN_ID 읽기(적재 단계가 사용) |
| `overview.py` | 개요 페이지 → `TB_PLAN_DATA` 기본정보(부처·기관·목표·내용·비중) |
| `budget.py` | 사업비 표 → `TB_PLAN_BUDGET` |
| `schedule.py` | 추진일정 표 → `TB_PLAN_SCHEDULE` |
| `performance.py` | 성과 표·본문 실적 → `TB_PLAN_PERFORMANCE`, 대표성과 → `TB_PLAN_ACHIEVEMENTS` |
| `quality.py` | 점검 리포트(`quality_*.csv`), 표 종류 짐작(탐지용) |
| `csv_writer.py` | CSV 컬럼 순서, `TB_PLAN_DATA` 합계 칸 계산, CSV 저장, 통계 출력 |
| `projects.py` | 현재 사업 관리: 사업 등록(매칭/`TEMP_`)·전환, 개요 값 반영, 부처명 재검색 |
| `core.py` | 페이지를 차례로 읽고 페이지·표 종류에 따라 위 모듈을 부름 |
| `pipeline.py` | 여러 JSON → CSV 한 벌(`main.py`·화면이 부르는 입구) |

## 13. 알려진 한계와 주의사항

- 페이지 종류와 표 종류를 키워드 규칙으로 정합니다. 문서 양식이 바뀌면 데이터가 빠질 수 있습니다. 한 페이지에는 종류가 하나만 붙으므로, 예를 들어 추진계획 페이지에 `특허`라는 글자가 있으면 `performance`로 분류되어 그 페이지의 일정 표를 읽지 않습니다.
- 사업비 표는 페이지 종류에 따라 인식 조건이 다릅니다(4절 표). `plan` 페이지에서는 표 첫 행에 `예산`이나 `사업비`가 있어야 하고, `overview` 페이지의 표는 사업비로 읽지 않습니다. 또 1단계에서 표 안에 `예산`이나 `백만원`이 있는데 첫 행에 `연도`가 없으면 임의의 헤더 행을 끼워 넣어, 2단계가 연도를 읽지 못하고 그 표를 건너뛸 수 있습니다.
- 새 내역사업은 그 페이지에 세부사업명이 있어야 등록됩니다. 내역사업명만 있는 페이지는 새 사업으로 인식되지 않고 직전 사업의 데이터로 처리될 수 있습니다.
- 대표성과는 본문에 `① 대표성과`가 있어야 읽습니다.
- CID 글꼴(글자 대신 `(cid:123)` 같은 코드가 나오는 PDF)은 코드를 지우는 것까지만 하므로 글자가 빠질 수 있습니다. 로그에 `CID 정리 후 텍스트 손실 심함`이 보이면 그 페이지를 직접 확인하십시오.
- 매칭은 이름만으로 하므로 잘못 짝지어질 수 있습니다(5절). 추정 매칭은 보류되지만, 확정으로 보는 `교차일치`도 같은 이름 조합이 우연히 반대로 맞은 다른 사업일 수 있습니다.
- `TB_PLAN_DATA.csv`의 `BIZ_NM`/`DETAIL_BIZ_NM`은 개요 페이지를 거친 사업의 경우 `BIZ_NM`=내역사업명, `DETAIL_BIZ_NM`=세부사업명으로 기록됩니다. 반면 매칭은 `BIZ_NM`=세부사업명, `DETAIL_BIZ_NM`=내역사업명 기준입니다. DB 컬럼의 실제 의미를 확인해 정리해야 합니다. 실제 DB가 반대로 저장되어 있으면 대부분 `교차일치`로 맞게 되며, 교차일치가 완전일치+정규화일치보다 많으면 2단계 로그에 `반대 방향으로 저장된 것으로 보임` 안내가 나옵니다. 이 CSV는 DB에 적재되지 않으므로 적재 결과에는 영향이 없고, `matching_reports/`의 사업명 칸이 이 CSV를 따릅니다(`matching_review.csv`는 PDF에서 읽힌 이름 그대로).
- 본문에서 뽑는 정성 실적은 `PERFORMANCE_YEAR`가 문서 연도로 들어갑니다. 표에서 읽는 정량 성과와 대표성과는 전년도입니다.
- 매칭되지 않은 신규 사업은 적재되지 않습니다. 사업을 BICS에 먼저 등록해야 합니다.
- 표 종류는 여전히 페이지 종류에 따라 정합니다(위 첫 항목). 점검 리포트의 `TABLE_UNREAD`는 "다른 종류로 보이는 표"를 알려 주기만 하고, 분류 규칙을 바꾸지는 않습니다.
- 점검 리포트의 기준은 합성 PDF로만 조정했습니다(합성 PDF에서는 0건). 실제 정부 PDF에서는 잡음이 많거나 놓치는 것이 있을 수 있으니, 처음 몇 번은 내용을 보고 기준을 조정하십시오.
- 같은 연도 문서 여러 개를 한 번에 돌리면, 이름이 같은 사업은 한 사업으로 이어서 담깁니다.
- 실제 Oracle DB와 실제 정부 PDF로는 검증하지 못했습니다. 자동 테스트는 가짜 DB와 합성 PDF로만 했습니다. 실제 DB에서는 처음에 PDF 한 개 정도로 결과를 확인한 뒤 늘려 가십시오.

## 14. 문제 해결

| 증상 | 원인 | 조치 |
|---|---|---|
| DB 단계 없이 CSV만 생김 | `.env`의 비밀번호가 비었거나 `oracledb` 미설치 | 8절대로 `.env`를 채우고 `pip install -r requirements.txt` |
| `ORA-12541` | DB 서버에 닿지 않음(서버 중지, 사내망 미접속 등) | 사내망 연결과 `ORACLE_HOST`/`ORACLE_PORT` 확인 |
| `ORA-01017` | 계정 또는 비밀번호가 틀림 | `.env`의 계정명과 비밀번호 확인 |
| `ORA-02291` (FK 위반) | 그 PLAN_ID가 BICS_DEV의 `TB_PLAN_DATA`에 없음 | 로그의 `TB_PLAN_DATA 복사` 줄에서 복사 실패 여부 확인 |
| 적재 0건, `이미 적재된 PLAN_ID … 건너뜀` | 이전에 같은 사업을 이미 넣음 | 다시 넣으려면 `--replace` |
| 모든 PLAN_ID가 `TEMP_` | `--skip-db`로 실행했거나 2단계의 DB 접속 실패(`DB 연결 실패 - PLAN_ID 매칭 없이 진행` 경고) | DB 설정을 확인하고 `--skip-db` 없이 다시 실행 |
| 매칭률이 낮음 | 사업명 표기 차이, 또는 파일명 연도가 틀려 다른 연도와 비교함 | `matching_review.csv`의 미매칭 행 확인, 파일명의 20XX 확인 |
| 매칭됐는데 적재가 안 됨 | 추정 매칭이거나 같은 PLAN_ID에 추정 매칭이 섞여 보류됨(`skipped_tentative`, 로그의 `추정보류`) | `matching_review.csv`의 `LOAD` 확인 → 맞으면 대응표에 추가(5절) 후 다시 실행, 급하면 `--include-tentative` |
| 대응표에 넣었는데 무시됨 | DB에 없는 PLAN_ID이거나 DB에는 다른 연도 사업으로 등록됨(`대응표의 PLAN_ID …` 경고), 연도·이름이 PDF에서 읽힌 것과 다름, 엑셀이 cp949로 저장해 글자가 `?`로 바뀜, 행에 경고(`YEAR가 숫자가 아님`, `PLAN_ID 빈칸`)가 남 | 로그의 대응표 경고 확인. `BIZ_NM`/`DETAIL_BIZ_NM`은 DB 이름이 아니라 `matching_review.csv`의 PDF 이름을 그대로 씀. "CSV UTF-8"로 다시 저장 |
| `matching_review.csv … 적재를 중단합니다` | 검토 파일이 있는데 읽을 수 없거나 `PLAN_ID`·`LOAD` 컬럼이 없음(엑셀에서 열을 지웠거나 다른 파일로 덮어씀) | 정규화를 다시 실행해 새로 만들거나, 보류 없이 넣으려면 `--include-tentative` |
| 예산이나 일정이 0건 | 페이지 종류나 표 첫 행이 규칙과 다름 | `output/*.json`에서 해당 페이지의 `category`와 `tables[].data` 첫 행 확인(13절) |

## 15. 테스트

```powershell
pip install pytest
python -m pytest tests/ -q
```

DB 없이 돌아갑니다(현재 120건). 매칭 단계별 동작과 확정/추정 구분, 대응표(우선순위, 인코딩, 깨진 행, DB에 없거나 연도가 다른 PLAN_ID, confirm 도구), 일정 날짜 계산, 페이지 오류가 나도 문서 전체가 멈추지 않는지, 문서가 바뀔 때 사업 기억을 비우는지, CSV 컬럼, 점검 리포트의 각 코드, 그리고 가짜 DB로 적재 규칙(`TEMP_` 제외, 추정 보류와 `--include-tentative`, 검토 파일이 없거나 읽을 수 없을 때, 기존 사업 건너뛰기, `--replace`, ID 번호 이어 매기기, 실패 건수 집계)을 검증합니다.

골든 테스트(`tests/test_golden.py`)는 `tests/golden/<케이스>/`의 입력 JSON을 정규화해 `expected/`의 정답 CSV(`TB_PLAN_*` 5개, `matching_review.csv`, `quality_summary.csv`)와 행·칸 단위로 비교합니다. 지금은 합성 PDF로 만든 예시 케이스 하나(`synth_2024_matching`)만 있으며, 이 정답은 "현재 코드의 결과"라서 값이 원문과 맞는지는 보장하지 않습니다. 실제 PDF로 정답을 만들려면 다음처럼 초안을 만들고, `expected/`의 CSV를 사람이 원문과 대조해 고친 뒤 커밋합니다. 자세한 절차는 `tests/golden/README.md`에 있습니다.

```powershell
python tools/make_golden.py input\2024년도_생명공학육성시행계획.pdf real_2024 --db-csv my_db.csv
```

## 16. 용어 정리

| 용어 | 뜻 |
|---|---|
| 세부사업 | 부처 예산 단위의 상위 사업. 매칭할 때 DB의 `BIZ_NM`과 비교 |
| 내역사업 | 세부사업 아래의 하위 사업. 이 프로그램의 데이터 단위. 매칭할 때 DB의 `DETAIL_BIZ_NM`과 비교 |
| PLAN_ID | DB에서 사업 하나를 가리키는 고유 번호 |
| 매칭 | PDF의 사업 이름으로 DB의 PLAN_ID를 찾는 일 |
| 정규화 | PDF에서 꺼낸 글과 표를 DB 테이블 모양으로 정리하는 일(2단계) |
| 하위 테이블 | 사업 하나에 여러 행이 딸린 테이블 4개(예산, 일정, 성과, 대표성과) |
| FK | 하위 테이블의 PLAN_ID는 `TB_PLAN_DATA`에 있는 값이어야 한다는 DB 규칙 |
| BICS / BICS_DEV | 기존 사업 목록을 조회만 하는 계정 / 데이터를 넣는 계정 |
| `TEMP_` ID | 매칭에 실패한 사업에 붙이는 임시 번호. DB에 넣지 않음 |
| 대응표 | 사람이 확인한 "PDF 사업명 ↔ PLAN_ID" 짝을 적은 `plan_id_mapping.csv`. 매칭에서 가장 먼저 봄 |
| 확정 / 추정 | 두 이름이 모두 맞은 매칭(대응표 포함) / 한쪽 이름만 맞았거나 비슷한 정도의 매칭 |
| 보류 | 추정 매칭이 섞인 PLAN_ID를 적재하지 않고 남겨 두는 것. `matching_review.csv`의 `LOAD` 칸 |
| 점검 리포트 | 정규화 중 이상해 보인 곳을 모은 `quality_summary.csv`·`quality_issues.csv` |

## 개발자

- 개발: MINANI
- 버전: 2.0
- 최종 업데이트: 2026-12-21

## 라이선스

MIT License
