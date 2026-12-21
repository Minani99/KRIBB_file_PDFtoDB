"""JSON(PDF 추출 결과) → 정부 표준 테이블(TB_PLAN_*) CSV 정규화 패키지

어디를 고치면 되나:
  text_utils.py   특수문자 정리, 매칭용 정규화, 『부처명』 추출
  matching.py     PDF 사업명 ↔ DB 사업(PLAN_ID) 매칭 규칙
  overview.py     사업 개요 페이지 → TB_PLAN_DATA 기본정보(부처·기관·목표·내용·비중)
  budget.py       사업비 표 → TB_PLAN_BUDGET
  schedule.py     추진일정 표 → TB_PLAN_SCHEDULE
  performance.py  성과 표·본문 실적 → TB_PLAN_PERFORMANCE, 대표성과 → TB_PLAN_ACHIEVEMENTS
  csv_writer.py   CSV 컬럼 순서, TB_PLAN_DATA 합계 칸 집계, CSV 저장, 통계 출력
  projects.py     현재 사업 문맥: 사업 등록(PLAN_ID 매칭/TEMP_)·전환, 개요 값 반영, 부처명 재검색
  core.py         페이지 순회·표 종류 판별 후 위 모듈 호출 (GovernmentStandardNormalizer)
  pipeline.py     여러 JSON 파일 → CSV 한 벌 (main.py / streamlit_app.py 진입점)
"""
from .core import GovernmentStandardNormalizer
from .pipeline import normalize_json_files

__all__ = ['GovernmentStandardNormalizer', 'normalize_json_files']
