"""JSON(PDF 추출 결과) → 정부 표준 테이블(TB_PLAN_*) CSV 정규화 패키지

어디를 고치면 되나:
  text_utils.py   특수문자 정리, 매칭용 정규화, 『부처명』 추출
  matching.py     PDF 사업명 ↔ DB 사업(PLAN_ID) 매칭 규칙, 확정/추정/미매칭 상태
  mapping.py      사람이 확인한 대응표(plan_id_mapping.csv) 읽기·추가 (python -m normalization.mapping confirm)
  review.py       matching_review.csv (사업별 매칭 상태, 적재/보류/제외)
  quality.py      점검 리포트 quality_summary.csv / quality_issues.csv, 표 종류 추정(탐지용)
  overview.py     사업 개요 페이지 → TB_PLAN_DATA 기본정보(부처·기관·목표·내용·비중)
  budget.py       사업비 표 → TB_PLAN_BUDGET
  schedule.py     추진일정 표 → TB_PLAN_SCHEDULE
  performance.py  성과 표·본문 실적 → TB_PLAN_PERFORMANCE, 대표성과 → TB_PLAN_ACHIEVEMENTS
  csv_writer.py   CSV 컬럼 순서, TB_PLAN_DATA 합계 칸 집계, CSV 저장, 통계 출력
  projects.py     현재 사업 문맥: 사업 등록(PLAN_ID 매칭/TEMP_)·전환, 개요 값 반영, 부처명 재검색
  core.py         페이지 순회·표 종류 판별 후 위 모듈 호출 (GovernmentStandardNormalizer)
  pipeline.py     여러 JSON 파일 → CSV 한 벌 (main.py / streamlit_app.py 진입점)
"""
__all__ = ['GovernmentStandardNormalizer', 'normalize_json_files']


def __getattr__(name):
    """공개 이름은 처음 쓸 때 import (`python -m normalization.mapping` 실행 시 mapping이 두 번 로드되지 않도록)"""
    if name == 'GovernmentStandardNormalizer':
        from .core import GovernmentStandardNormalizer
        return GovernmentStandardNormalizer
    if name == 'normalize_json_files':
        from .pipeline import normalize_json_files
        return normalize_json_files
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
