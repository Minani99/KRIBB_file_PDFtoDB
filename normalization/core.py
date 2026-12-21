"""정규화 본체 - PDF에서 뽑은 JSON 페이지를 순서대로 읽어 테이블별 레코드로 모음

- 문맥(current_context): "지금 어느 사업(sub_project_id)의 페이지인가"와 문서/실적/계획 연도.
  페이지에 사업명이 나오면 사업을 등록(PLAN_ID 매칭, 실패 시 TEMP_)하거나 이미 본 사업으로 전환하고,
  사업명이 없는 페이지는 직전 사업에 속한 것으로 봄
  (사업 등록·전환·개요 반영은 projects.py의 믹스인에 있음)
- 페이지 category별 분기: overview → overview.py, performance → 성과 표/예산 표/본문 실적,
  plan → 일정 표(schedule.py)/예산 표(budget.py). '① 대표성과'는 category와 무관하게 추출
- 표·본문을 레코드로 바꾸는 규칙은 각 모듈의 순수 함수에 있고, 이 클래스는 문맥에서
  PLAN_ID·연도를 꺼내 넘기고 결과를 self.data에 쌓는 역할만 함
"""
import json
import logging
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import budget, csv_writer, performance, schedule
from .matching import PlanMatcher
from .projects import ProjectContextMixin
from .text_utils import clean_text, normalize_for_matching, table_header_text

logger = logging.getLogger(__name__)


def classify_table(page_category: str, header_text: str) -> Optional[str]:
    """표 첫 행(header_text)으로 표 종류 판별 → 'budget' | 'performance' | 'schedule' | None(무시)"""
    if page_category == 'performance':
        # 예산 테이블인지 확인 (performance 카테고리에 예산 테이블이 있을 수 있음)
        if '사업비' in header_text or ('구분' in header_text and '실적' in header_text and '계획' in header_text):
            return 'budget'
        return 'performance'
    if page_category == 'plan':
        if '일정' in header_text or '분기' in header_text or '추진' in header_text:
            return 'schedule'
        if '예산' in header_text or '사업비' in header_text:
            return 'budget'
    return None


class GovernmentStandardNormalizer(ProjectContextMixin):
    """정부 표준 형식으로 정규화"""

    # CSV 컬럼 상수 (csv_writer 모듈의 값을 그대로 노출)
    PLAN_DATA_COLUMNS = csv_writer.PLAN_DATA_COLUMNS
    BUDGET_COLUMNS = csv_writer.BUDGET_COLUMNS
    SCHEDULE_COLUMNS = csv_writer.SCHEDULE_COLUMNS
    PERFORMANCE_COLUMNS = csv_writer.PERFORMANCE_COLUMNS
    ACHIEVEMENT_COLUMNS = csv_writer.ACHIEVEMENT_COLUMNS
    RAW_DATA_COLUMNS = csv_writer.RAW_DATA_COLUMNS

    # 기존 이름 호환 (순수 함수 위임)
    _clean_text = staticmethod(clean_text)
    _normalize_for_matching = staticmethod(normalize_for_matching)
    _append_indicator_values = staticmethod(performance.append_indicator_values)
    _group_by_plan_id = staticmethod(csv_writer.group_by_plan_id)
    _write_csv = staticmethod(csv_writer.write_csv)

    def __init__(self, json_path: str, output_dir: str, db_manager=None):
        self.json_path = Path(json_path)
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(exist_ok=True)
        self.db_manager = db_manager  # Oracle DB 연결 (PLAN_ID 매칭용)

        # 파일명에서 연도 추출 (예: "2024년도 생명공학육성시행계획.json" -> 2024)
        document_year = 0000  # 기본값
        filename = self.json_path.stem  # 확장자 제외한 파일명

        year_match = re.search(r'(20\d{2})', filename)
        if year_match:
            document_year = int(year_match.group(1))

        logger.info(f" 문서 연도 추출: {filename} -> {document_year}년")

        # ID 카운터 (Oracle DB 형식: 년도 + 일련번호)
        self.id_counters = {
            'sub_project': 1,
            'raw_data': 1,
        }

        # sub_project_id → PLAN_ID 매핑 (Oracle DB용)
        self.plan_id_mapping = {}  # {sub_project_id: PLAN_ID}

        # 데이터 저장소 (Oracle DB 스키마와 동일한 구조)
        self.data = {
            'plan_data': [],     # 메인 테이블 (TB_PLAN_DATA용 - 회사 기존 스키마)
            'budgets': [],       # 예산 상세 (TB_PLAN_BUDGET용 - 1:N)
            'schedules': [],     # 일정 상세 (TB_PLAN_SCHEDULE용 - 1:N)
            'performances': [],  # 성과 상세 (TB_PLAN_PERFORMANCE용 - 1:N)
            'achievements': [],  # 대표성과 (TB_PLAN_ACHIEVEMENTS용 - 1:N)
            'raw_data': [],      # 원본 데이터 (감사용, DB 적재 안함)
        }

        # 컨텍스트
        self.current_context = {
            'sub_project_id': None,
            'document_year': document_year,
            'performance_year': document_year - 1,  # 성과는 전년도
            'plan_year': document_year  # 계획은 당해년도
        }

        # 검증 통계
        self.validation_stats = {
            'total_pages': 0,
            'total_tables': 0,
            'processed_tables': 0,
            'normalized_records': 0,
            'errors': []  # [(page_number, 오류 메시지), ...]
        }

        # 이미 경고한 중복 PLAN_ID (여러 JSON을 처리할 때 같은 경고 반복 방지)
        self._warned_duplicate_plan_ids = set()

        # 기존 PLAN_DATA 캐시 (YEAR, BIZ_NM, DETAIL_BIZ_NM) -> PLAN_ID 와 매칭 인덱스
        self.matcher = PlanMatcher()
        if db_manager:
            self._load_existing_plan_data()

    # ------------------------------------------------------------------
    # 문맥 헬퍼
    # ------------------------------------------------------------------
    def _get_next_id(self, entity_type: str) -> int:
        """ID 생성"""
        current = self.id_counters[entity_type]
        self.id_counters[entity_type] += 1
        return current

    def _current_plan_id(self, default=''):
        """현재 사업의 PLAN_ID (매핑이 없으면 default)"""
        return self.plan_id_mapping.get(self.current_context['sub_project_id'], default)

    def _save_raw_data(self, data_type: str, content: Any,
                       page_number: int, table_index: int) -> int:
        """원본 데이터 저장 (감사용, DB에 적재하지 않음)"""
        raw_id = self._get_next_id('raw_data')

        self.data['raw_data'].append({
            'id': raw_id,
            'data_type': data_type,
            'data_year': self.current_context.get(f'{data_type}_year',
                                                  self.current_context['document_year']),
            'raw_content': json.dumps(content, ensure_ascii=False) if isinstance(content, (dict, list)) else str(content),
            'page_number': page_number,
            'table_index': table_index,
            'created_at': datetime.now().isoformat()
        })

        return raw_id

    # ------------------------------------------------------------------
    # 표·본문 → 레코드 (순수 함수에 문맥 값을 넘기는 얇은 래퍼)
    # ------------------------------------------------------------------
    def _extract_key_achievements(self, full_text: str, page_number: int) -> List[Dict]:
        """대표성과 추출 - TB_PLAN_ACHIEVEMENTS용"""
        if not self.current_context.get('sub_project_id'):
            return []
        return performance.extract_key_achievements(
            full_text, self._current_plan_id(), self.current_context['performance_year'])

    def _extract_qualitative_achievements(self, full_text: str, page_num: int) -> List[Dict]:
        """정성적 성과 추출 (텍스트 기반)"""
        if not self.current_context.get('sub_project_id'):
            return []
        year = self.current_context.get('plan_year', self.current_context.get('document_year'))
        return performance.extract_qualitative_achievements(full_text, self._current_plan_id(), year)

    def _normalize_schedule_data(self, period: str, task: str, detail: str,
                                 raw_data_id: int) -> List[Dict]:
        """일정 데이터 정규화 - 세부일정(task/detail)에서 실제 날짜 추출"""
        year = self.current_context['plan_year']
        if not self.current_context.get('sub_project_id'):
            return []
        return schedule.normalize_schedule_row(period, task, detail, self._current_plan_id(), year)

    def _normalize_performance_table(self, rows: List[List], raw_data_id: int) -> List[Dict]:
        """성과 테이블 정규화 - PLAN_ID만 사용"""
        year = self.current_context['performance_year']
        if not rows or len(rows) < 2:
            return []
        if not self.current_context.get('sub_project_id'):
            return []
        return performance.normalize_performance_rows(rows, self._current_plan_id(), year)

    def _normalize_budget_data(self, rows: List[List], raw_data_id: int) -> List[Dict]:
        """예산 데이터 정규화 - Oracle TB_PLAN_BUDGET 스키마에 맞춤"""
        if not rows or len(rows) < 2:
            return []
        if not self.current_context.get('sub_project_id'):
            return []
        #  PLAN_ID를 가져오되, 없으면 빈 문자열 (나중에 매칭)
        return budget.normalize_budget_rows(rows, self._current_plan_id())

    def _aggregate_plan_data_fields(self):
        """하위 테이블(BUDGET, SCHEDULE) → TB_PLAN_DATA 집계 필드 채우기"""
        csv_writer.aggregate_plan_data_fields(self.data['plan_data'], self.data['budgets'], self.data['schedules'])

    # ------------------------------------------------------------------
    # 페이지 순회
    # ------------------------------------------------------------------
    def _normalize_page(self, page: Dict) -> None:
        """페이지 1개 정규화 (내역사업 전환/등록 → 카테고리별 테이블 처리)"""
        page_num = page.get('page_number', 1)
        page_category = page.get('category')
        page_full_text = page.get('full_text', '')
        page_tables = page.get('tables', [])

        self.validation_stats['total_tables'] += len(page_tables)

        self._switch_or_register_project(page.get('sub_project'), page_full_text, page_tables)

        # sub_project_id가 여전히 없으면 경고 후 건너뛰기
        if not self.current_context.get('sub_project_id'):
            logger.debug(f" 페이지 {page_num}: sub_project_id 없음, 건너뜀")
            return

        # 원본 데이터 저장
        raw_data_id = self._save_raw_data(
            page_category or 'unknown',
            {'full_text': page_full_text, 'tables': page_tables},
            page_num,
            0
        )

        # ⭐ 대표성과는 모든 페이지에서 추출 (category와 무관)
        if '① 대표성과' in page_full_text:
            self.data['achievements'].extend(self._extract_key_achievements(page_full_text, page_num))

        # 카테고리별 처리
        if page_category == 'overview':
            # 사업개요 처리
            self._process_overview(page_full_text, page_tables, page_num, raw_data_id)
            return

        if page_category not in ('performance', 'plan'):
            return

        if page_category == 'performance':
            # 페이지 텍스트에서 정성적 성과 추출
            qualitative = self._extract_qualitative_achievements(page_full_text, page_num)
            if qualitative:
                self.data['performances'].extend(qualitative)
                self.validation_stats['normalized_records'] += len(qualitative)

        # 테이블 처리 (performance: 성과 또는 예산 / plan: 일정 또는 예산)
        for idx, table in enumerate(page_tables):
            rows = table.get('data', [])
            if not rows:
                continue
            self._process_table(page_category, table, rows, page_num, idx)
            self.validation_stats['processed_tables'] += 1

    def _process_table(self, page_category: str, table: Dict, rows: List[List], page_num: int, idx: int) -> None:
        """표 1개를 종류별로 정규화해 self.data에 추가"""
        if page_category == 'plan':
            # plan 페이지는 종류와 무관하게 원본을 먼저 저장
            table_raw_id = self._save_raw_data('plan', table, page_num, idx)

        kind = classify_table(page_category, table_header_text(rows))

        if page_category == 'performance':
            # performance 페이지는 종류에 따라 원본 data_type이 다름 (예산이면 'plan')
            table_raw_id = self._save_raw_data('plan' if kind == 'budget' else 'performance', table, page_num, idx)

        if kind == 'schedule':
            # 일정 테이블
            for period, task, detail in schedule.iter_schedule_rows(rows):
                normalized = self._normalize_schedule_data(period, task, detail, table_raw_id)
                self.data['schedules'].extend(normalized)
                self.validation_stats['normalized_records'] += len(normalized)
        elif kind == 'budget':
            # 예산 테이블
            normalized = self._normalize_budget_data(rows, table_raw_id)
            self.data['budgets'].extend(normalized)
            self.validation_stats['normalized_records'] += len(normalized)
        elif kind == 'performance':
            # 성과 테이블
            normalized = self._normalize_performance_table(rows, table_raw_id)
            self.data['performances'].extend(normalized)
            self.validation_stats['normalized_records'] += len(normalized)

    def normalize(self, json_data: Dict) -> bool:
        """JSON 데이터 정규화 (전체 처리)"""
        try:
            logger.info(f"[START] 정부 표준 정규화 시작")

            #  메타데이터에서 문서 연도 추출 (우선순위 1)
            metadata = json_data.get('metadata', {})
            if metadata and 'document_year' in metadata:
                self.current_context['document_year'] = metadata['document_year']
                logger.info(f"[YEAR] JSON metadata에서 연도 추출: {metadata['document_year']}년")
            #  JSON 파일명에서 추출한 연도 유지 (우선순위 2)
            else:
                logger.info(f"[YEAR] 파일명에서 연도 사용: {self.current_context['document_year']}년")

            self.current_context['performance_year'] = self.current_context['document_year'] - 1
            self.current_context['plan_year'] = self.current_context['document_year']

            # 페이지별 처리
            pages_data = json_data.get('pages', [])
            self.validation_stats['total_pages'] = len(pages_data)
            errors_before = len(self.validation_stats['errors'])

            for page in pages_data:
                page_num = page.get('page_number', 1)
                try:
                    self._normalize_page(page)
                except Exception as e:
                    # 한 페이지 오류로 문서 전체 처리가 중단되지 않도록 해당 페이지만 건너뜀
                    self.validation_stats['errors'].append((page_num, str(e)))
                    logger.error(f"[PAGE ERROR] 페이지 {page_num} 처리 중 오류 - 이 페이지만 건너뜀: {e}", exc_info=True)

            self._fill_unclassified_nation_organ(pages_data)
            self._warn_duplicate_plan_ids()

            page_errors = len(self.validation_stats['errors']) - errors_before
            if page_errors:
                failed_pages = [p for p, _ in self.validation_stats['errors'][errors_before:]]
                logger.warning(f"⚠️ 오류로 건너뛴 페이지 {page_errors}개: {failed_pages}")

            logger.info(f" 정규화 완료: {len(self.data['plan_data'])}개 내역사업")
            return True

        except Exception as e:
            logger.error(f"처리 실패: {e}", exc_info=True)
            return False

    # ------------------------------------------------------------------
    # 저장 / 통계
    # ------------------------------------------------------------------
    def save_to_csv(self):
        """CSV 저장 - TB_PLAN_DATA 기반 스키마"""
        #  TB_PLAN_DATA 집계 필드 계산 (하위 테이블 → TB_PLAN_DATA)
        self._aggregate_plan_data_fields()
        csv_writer.write_all_csv(self.output_dir, self.data)

    def print_statistics(self):
        """통계 출력"""
        csv_writer.print_statistics(self.data, self.validation_stats)
