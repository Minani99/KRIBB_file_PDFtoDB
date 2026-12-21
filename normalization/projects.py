"""현재 사업(내역사업) 문맥 관리 - 사업 등록·전환, PLAN_ID 매칭 위임, 개요 반영

- 페이지에 사업명이 나오면: 이미 본 사업(같은 문서 연도)이면 그 사업으로 전환(current_context['sub_project_id']),
  처음 보는 사업이면 PLAN_ID 매칭(matching.py) 후 TB_PLAN_DATA 레코드를 새로 만듦(실패 시 TEMP_연도_순번)
  매칭 상태·점수·사유·DB 쪽 이름은 레코드의 '_match_*', '_db_*' 키에 저장 (CSV에는 안 나감,
  matching_review.csv와 점검 리포트에서 사용)
- 개요 페이지: overview.py가 만든 필드 값을 현재 사업 레코드에 덮어씀
- 문서 끝: 부처명이 '미분류'인 사업을 사업명이 나오는 페이지의 『』로 재검색, 같은 PLAN_ID 중복 배정 경고
- GovernmentStandardNormalizer(core.py)가 상속해 쓰는 믹스인. self.data / current_context /
  plan_id_mapping / matcher / _get_next_id / _current_plan_id 는 core.py에서 정의됨
"""
import logging
from typing import Any, Dict, List

from . import overview
from .matching import MatchResult, STATUS_CONFIRMED, duplicate_plan_id_groups
from .text_utils import clean_text, extract_bracket_text

logger = logging.getLogger(__name__)


class ProjectContextMixin:
    """사업 등록·전환·개요 반영 (GovernmentStandardNormalizer 전용 믹스인)"""


    # ------------------------------------------------------------------
    # PLAN_ID 매칭 (matching.PlanMatcher 위임)
    # ------------------------------------------------------------------
    @property
    def existing_plan_data(self):
        """기존 PLAN_DATA 캐시 {(YEAR, BIZ_NM, DETAIL_BIZ_NM): PLAN_ID}"""
        return self.matcher.existing_plan_data

    @existing_plan_data.setter
    def existing_plan_data(self, value) -> None:
        # 통째로 교체되면 인덱스를 다시 만들도록 무효화
        self.matcher.existing_plan_data = value

    def _load_existing_plan_data(self):
        """기존 PLAN_DATA를 DB에서 로드 (캐시용)"""
        self.matcher.load_from_db(self.db_manager)

    def _build_match_index(self) -> None:
        """매칭 인덱스 재생성 (existing_plan_data를 제자리에서 값만 바꾼 경우 직접 호출)"""
        self.matcher.build_index()

    def _get_match_index(self) -> Dict[str, Any]:
        """매칭 인덱스 반환 (없거나 원본 dict가 바뀌었으면 재생성)"""
        return self.matcher.get_index()

    def _find_best_match(self, year, biz_name, detail_biz_name, threshold=80):
        """다단계 매칭 → (plan_id, score, reason) 또는 (None, 0, None)"""
        return self.matcher.find_best_match(year, biz_name, detail_biz_name, threshold)

    def _find_match(self, year, biz_name, detail_biz_name, threshold=80) -> MatchResult:
        """다단계 매칭 → MatchResult (상태·DB 쪽 이름 포함)"""
        return self.matcher.find_match(year, biz_name, detail_biz_name, threshold)

    # ------------------------------------------------------------------
    # 사업 등록 / 개요
    # ------------------------------------------------------------------
    def _process_overview(self, full_text: str, tables: List[Dict], page_number: int, raw_data_id: int):
        """사업개요 처리 - TB_PLAN_DATA 업데이트 (개선 버전)"""

        sub_id = self.current_context.get('sub_project_id')
        if not sub_id:
            return
        self.quality.overview_seen(sub_id)

        # 테이블에서 기본 정보 추출 (다양한 키워드 매칭) + 본문 패턴 추출
        table_fields = overview.collect_table_fields(tables)
        text_fields = overview.extract_text_fields(full_text)

        # 현재 사업의 TB_PLAN_DATA 레코드를 업데이트
        # (PLAN_ID로 찾으면 같은 PLAN_ID가 여러 사업에 배정됐을 때 첫 사업만 덮어쓰게 되므로 내부 ID로 찾음)
        for plan_data in self.data['plan_data']:
            if plan_data['_internal_id'] == sub_id:
                updates = overview.build_overview_updates(table_fields, text_fields, full_text)

                # 필수 필드 - NULL 방지
                if updates['NATION_ORGAN_NM'] is None:
                    logger.warning(f" 부처명 미추출: {plan_data.get('BIZ_NM', 'unknown')}")
                    updates['NATION_ORGAN_NM'] = "미분류"

                plan_data.update(updates)

                # 디버그 로그 (처음 3개 사업만): 개요에서 채운 칸과 비어 있는 칸
                if plan_data['NUM'] <= 3:
                    fields = ('BIZ_TYPE', 'LEAD_ORGAN_NM', 'MNG_ORGAN_NM', 'LAST_GOAL', 'BIZ_CONTENTS')
                    filled = [f for f in fields if plan_data.get(f)]
                    empty = [f for f in fields if not plan_data.get(f)]
                    logger.debug(f"PLAN_ID {plan_data['PLAN_ID']} (p.{page_number}) overview 업데이트 - "
                                 f"채움: {filled or '없음'}, 비어 있음: {empty or '없음'}")
                break

    def _process_sub_project(self, text: str, tables: List[Dict]) -> bool:
        """내역사업 처리 - TB_PLAN_DATA 생성"""
        biz_name, detail_biz_name = overview.extract_project_names(text, tables)

        if not biz_name:
            return False

        #  DETAIL_BIZ_NM이 없으면 BIZ_NM을 기본값으로 사용
        if not detail_biz_name:
            detail_biz_name = biz_name
            logger.debug(f"   DETAIL_BIZ_NM 없음 → BIZ_NM 사용: {biz_name}")

        # 이미 등록된 내역사업인지 체크 (BIZ_NM + DETAIL_BIZ_NM 조합으로 정확히 매칭)
        # _process_overview가 BIZ_NM/DETAIL_BIZ_NM을 덮어쓰고 정리하므로,
        # JSON에서 읽은 원본 값(_src_biz/_src_detail)으로도 비교해 같은 사업이 중복 생성되지 않게 함
        # 연도가 다른 문서(예: 2023년도·2024년도 시행계획)의 같은 이름 사업은 별개 레코드
        doc_year = self.current_context['document_year']
        for plan_data in self.data['plan_data']:
            if plan_data.get('YEAR') != doc_year:
                continue
            # BIZ_NM과 DETAIL_BIZ_NM 둘 다 일치해야 재사용
            if ((plan_data.get('BIZ_NM') == biz_name and
                 plan_data.get('DETAIL_BIZ_NM') == detail_biz_name) or
                (plan_data.get('_src_biz') == biz_name and
                 plan_data.get('_src_detail') == detail_biz_name)):
                self.current_context['sub_project_id'] = plan_data['_internal_id']
                logger.info(f"[REUSE] 기존 내역사업 재사용: {biz_name} / {detail_biz_name} (PLAN_ID: {plan_data['PLAN_ID']})")
                return True

        #  스마트 매칭으로 기존 Oracle DB에서 PLAN_ID 조회
        year = self.current_context['document_year']

        logger.info(f"[MATCH] 매칭 시도: YEAR={year}, BIZ_NM='{biz_name}', DETAIL_BIZ_NM='{detail_biz_name}'")

        # 스마트 매칭 수행 (원본 텍스트 그대로 사용)
        match = self._find_match(year, biz_name, detail_biz_name)
        existing_plan_id = match.plan_id

        if existing_plan_id:
            if match.status == STATUS_CONFIRMED:
                logger.info(f"[OK] 확정 ({match.reason}): {detail_biz_name} -> {existing_plan_id}")
            else:
                logger.info(f"[PARTIAL] 추정 ({match.score}점, {match.reason}): {detail_biz_name} -> {existing_plan_id} "
                            f"(DB: '{match.db_biz}' / '{match.db_detail}') - 적재 보류, matching_review.csv 확인")
        else:
            logger.warning(f"[FAIL] 매칭 실패 - BIZ_NM: '{biz_name}', DETAIL_BIZ_NM: '{detail_biz_name}'")

        # 새로운 내역사업 생성
        sub_id = self._get_next_id('sub_project')

        # PLAN_ID 결정
        if existing_plan_id:
            # ✅ DB에서 매칭 성공 → 기존 PLAN_ID 그대로 사용
            plan_id = existing_plan_id
            logger.info(f"[USE] 기존 PLAN_ID 사용: {plan_id}")
        else:
            # ❌ DB에서 매칭 실패 → 임시 PLAN_ID 부여
            plan_id = f"TEMP_{year}_{str(sub_id).zfill(4)}"
            logger.warning(f"[TEMP] 임시 PLAN_ID 생성: {plan_id}")

        # TB_PLAN_DATA 레코드 생성 (회사 기존 43개 컬럼)
        #  페이지 텍스트에서 부처명(NATION_ORGAN_NM) 추출
        plan_data_record = overview.new_plan_record(
            sub_id, plan_id, self.current_context['document_year'],
            biz_name, detail_biz_name, extract_bracket_text(text))
        # 매칭 결과 (내부용 '_' 키 - CSV에는 나가지 않음)
        plan_data_record.update({
            '_match_status': match.status,
            '_match_score': match.score,
            '_match_reason': match.reason or '',
            '_db_biz': match.db_biz,
            '_db_detail': match.db_detail,
        })

        self.data['plan_data'].append(plan_data_record)
        self.quality.project_registered(sub_id)
        self.current_context['sub_project_id'] = sub_id
        self.plan_id_mapping[sub_id] = plan_id  # 매핑 저장

        logger.info(f"[NEW] 내역사업 등록: {detail_biz_name} (ID: {sub_id}, PLAN_ID: {plan_id})")
        return True

    def _switch_or_register_project(self, page_sub_project, page_full_text: str, page_tables: List[Dict]) -> None:
        """페이지의 사업 정보로 현재 사업을 전환하거나 새로 등록 (정보가 없으면 이전 사업 유지)"""
        # sub_project가 페이지에 명시되어 있으면 설정/전환 (null이 아닐 때만)
        if page_sub_project:
            # 이미 등록된 내역사업인지 체크 (BIZ_NM = 내역사업명)
            existing_project = None
            doc_year = self.current_context['document_year']
            for plan_data in self.data['plan_data']:
                # BIZ_NM(내역사업명)으로 매칭 (같은 문서 연도의 사업만 - 다른 연도 사업으로 전환되지 않게)
                if plan_data['BIZ_NM'] == page_sub_project and plan_data.get('YEAR') == doc_year:
                    existing_project = plan_data
                    break

            if existing_project:
                # 기존 프로젝트로 전환
                if self.current_context.get('sub_project_id') != existing_project['_internal_id']:
                    self.current_context['sub_project_id'] = existing_project['_internal_id']
                    logger.info(f"[SWITCH] 내역사업 전환: {page_sub_project} (PLAN_ID: {existing_project['PLAN_ID']})")
            else:
                # 새로운 내역사업 처리
                self._process_sub_project(page_full_text, page_tables)
        elif '내역사업명' in page_full_text or '세부사업명' in page_full_text:
            # 페이지에 sub_project 정보가 없지만 텍스트에 있으면 찾기
            self._process_sub_project(page_full_text, page_tables)
        # else: 내역사업 정보가 없으면 이전 페이지의 sub_project_id를 유지

    def _fill_unclassified_nation_organ(self, pages_data: List[Dict]) -> None:
        """최종 단계: '미분류' NATION_ORGAN_NM을 해당 사업명이 나오는 페이지의 『』에서 재검색"""
        logger.info(" 미분류 부처명 재검색 중...")
        for plan_data in self.data['plan_data']:
            if plan_data['NATION_ORGAN_NM'] == "미분류":
                # 해당 내역사업의 모든 페이지에서 『』 패턴 찾기
                sub_project_name = plan_data['BIZ_NM']  # 내역사업명

                for page in pages_data:
                    page_full_text = page.get('full_text', '')

                    # 이 페이지가 해당 내역사업과 관련있는지 확인
                    if sub_project_name in page_full_text:
                        nation_organ = extract_bracket_text(page_full_text)
                        if nation_organ is not None:
                            plan_data['NATION_ORGAN_NM'] = clean_text(nation_organ, 768)
                            logger.info(f" 부처명 발견: {sub_project_name} -> {nation_organ}")
                            break

    def _warn_duplicate_plan_ids(self) -> None:
        """TEMP가 아닌 같은 PLAN_ID가 서로 다른 사업 2건 이상에 배정되면 경고 (잘못된 매칭 의심)"""
        for plan_id, records in duplicate_plan_id_groups(self.data['plan_data']).items():
            if plan_id in self._warned_duplicate_plan_ids:
                continue
            self._warned_duplicate_plan_ids.add(plan_id)
            names = ', '.join(f"'{r.get('BIZ_NM')}/{r.get('DETAIL_BIZ_NM')}'" for r in records)
            logger.warning(
                f"⚠️ 같은 PLAN_ID {plan_id}가 사업 {len(records)}건에 배정됨 - 매칭 오류 가능성, 확인 필요: {names}"
            )
