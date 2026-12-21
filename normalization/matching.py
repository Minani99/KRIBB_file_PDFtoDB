"""PLAN_ID 매칭 - PDF에서 읽은 사업명을 DB(TB_PLAN_DATA)의 기존 사업과 연결

- 입력: PDF 개요 페이지의 (문서 연도, 세부사업명 BIZ_NM, 내역사업명 DETAIL_BIZ_NM)
- 비교 대상: DB에서 읽어 둔 {(YEAR, BIZ_NM, DETAIL_BIZ_NM): PLAN_ID} (existing_plan_data)
  + 사람이 확인한 대응표(plan_id_mapping.csv, mapping.py가 읽어 set_mapping으로 넘김)
- 규칙(먼저 맞는 단계에서 끝남): 대응표(100) → 완전일치(100) → 정규화일치(99) → 교차일치(98)
  → DETAIL일치(95) → BIZ일치(93) → fuzzywuzzy 유사도(threshold 이상)
- 상태: 확정(대응표/완전일치/정규화일치/교차일치 - 두 이름이 모두 맞음)
        추정(DETAIL일치/BIZ일치/유사도 - 한쪽만 맞았거나 비슷함, 사람이 확인해야 함) / 미매칭
- 출력: find_match → MatchResult(상태·DB 쪽 이름 포함),
        find_best_match → (PLAN_ID, 점수, 사유) 또는 (None, 0, None) (예전 형식 유지)
  실패하면 projects.py가 TEMP_ PLAN_ID를 부여
- 완전/정규화 일치는 미리 만든 dict 인덱스로 조회하고, 3단계 이후만 같은 연도 후보를 순회
"""
import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from fuzzywuzzy import fuzz

from .text_utils import normalize_for_matching

logger = logging.getLogger(__name__)

# dict 조회에서 "키 없음"과 "값이 None"을 구분하기 위한 표식
_MISSING = object()

# 매칭 상태
STATUS_CONFIRMED = '확정'
STATUS_TENTATIVE = '추정'
STATUS_UNMATCHED = '미매칭'

# 매칭 사유
REASON_MAPPING = '대응표'
# 두 이름이 모두 정확히(또는 정규화 후) 맞은 사유 → 확정. 나머지 사유는 추정
CONFIRMED_REASONS = frozenset({REASON_MAPPING, '완전일치', '정규화일치', '교차일치'})


def match_status(plan_id: Optional[str], reason: Optional[str]) -> str:
    """(PLAN_ID, 사유) → 확정 / 추정 / 미매칭"""
    if not plan_id:
        return STATUS_UNMATCHED
    return STATUS_CONFIRMED if reason in CONFIRMED_REASONS else STATUS_TENTATIVE


def reason_group(reason: Optional[str]) -> str:
    """사유 문자열의 종류 ('유사도(BIZ:..)=90' → '유사도', 없음 → '미매칭') - 로그 집계용"""
    if not reason:
        return STATUS_UNMATCHED
    return reason.split('(')[0]


def mapping_key(year: Any, biz_name: Optional[str], detail_biz_name: Optional[str]) -> Tuple[Any, str, str]:
    """대응표 조회 키 (연도, 정규화 세부사업명, 정규화 내역사업명)"""
    return (year,
            normalize_for_matching((biz_name or '').strip()),
            normalize_for_matching((detail_biz_name or '').strip()))


@dataclass(frozen=True)
class MatchResult:
    """매칭 결과 1건 (db_biz/db_detail: 매칭된 DB 행의 원래 이름 - 사람이 비교해 보도록)"""
    plan_id: Optional[str]
    score: int
    reason: Optional[str]
    status: str
    db_biz: str = ''
    db_detail: str = ''

    def as_tuple(self) -> Tuple[Optional[str], int, Optional[str]]:
        """예전 find_best_match 반환 형식 (plan_id, score, reason)"""
        return (self.plan_id, self.score, self.reason)


def _result(plan_id, score, reason, db_biz='', db_detail='') -> MatchResult:
    return MatchResult(plan_id, score, reason, match_status(plan_id, reason), db_biz or '', db_detail or '')


_NO_MATCH = MatchResult(None, 0, None, STATUS_UNMATCHED)


class PlanMatcher:
    """기존 PLAN_DATA 캐시·대응표와 매칭 인덱스를 보관하고 최적 PLAN_ID를 찾음"""

    def __init__(self):
        self._existing_plan_data: Dict[Tuple[Any, str, str], Optional[str]] = {}
        self._match_index: Optional[Dict[str, Any]] = None
        # 대응표 {mapping_key: PLAN_ID} (사람이 확인한 짝, 가장 먼저 조회)
        self._mapping: Dict[Tuple[Any, str, str], str] = {}
        self._warned_mapping_ids = set()  # DB 목록에 없어 무시한 대응표 (연도, PLAN_ID) (경고 1번만)

    # ------------------------------------------------------------------
    # 기존 PLAN_DATA 캐시
    # ------------------------------------------------------------------
    @property
    def existing_plan_data(self) -> Dict[Tuple[Any, str, str], Optional[str]]:
        """기존 PLAN_DATA 캐시 {(YEAR, BIZ_NM, DETAIL_BIZ_NM): PLAN_ID}"""
        return self._existing_plan_data

    @existing_plan_data.setter
    def existing_plan_data(self, value: Dict[Tuple[Any, str, str], Optional[str]]) -> None:
        # 통째로 교체되면 인덱스를 다시 만들도록 무효화
        self._existing_plan_data = value
        self._match_index = None

    def load_from_db(self, db_manager) -> None:
        """기존 PLAN_DATA를 DB에서 로드 (캐시용)"""
        logger.info("🔄 기존 PLAN_DATA 로드 중...")
        try:
            if not db_manager:
                logger.warning("⚠️ DB 매니저가 없습니다. 매칭 불가능.")
                return

            if not db_manager.connection:
                logger.warning("⚠️ DB 연결이 없습니다. 매칭 불가능.")
                return

            cursor = db_manager.connection.cursor()
            query = """
                SELECT PLAN_ID, YEAR, BIZ_NM, DETAIL_BIZ_NM
                FROM TB_PLAN_DATA
                WHERE DELETE_YN = 'N'
            """
            cursor.execute(query)

            count = 0
            for plan_id, year, biz_nm, detail_biz_nm in cursor:
                count += 1
                # ⭐ 원본 그대로 저장 (trim만 적용)
                biz_nm_clean = biz_nm.strip() if biz_nm else ""
                detail_biz_nm_clean = detail_biz_nm.strip() if detail_biz_nm else ""

                key = (year, biz_nm_clean, detail_biz_nm_clean)
                self.existing_plan_data[key] = plan_id.strip() if plan_id else None

                # 디버깅: 각 연도별 처음 2개만 출력
                if count <= 10:
                    logger.info(f"   DB 키: ({year}, '{biz_nm_clean[:30]}...', '{detail_biz_nm_clean[:30]}...') -> {plan_id}")

            cursor.close()
            # 로드 직후 매칭 인덱스를 한 번만 생성
            self.build_index()
            logger.info(f"✅ 기존 PLAN_DATA 로드 완료: {len(self.existing_plan_data)}건")
        except Exception as e:
            logger.error(f"❌ 기존 PLAN_DATA 로드 실패: {e}", exc_info=True)

    # ------------------------------------------------------------------
    # 매칭 인덱스
    # ------------------------------------------------------------------
    def build_index(self) -> None:
        """
        existing_plan_data로부터 매칭용 인덱스를 한 번에 생성

        - exact:      (year, strip(BIZ), strip(DETAIL)) → (PLAN_ID, BIZ, DETAIL)  (먼저 들어온 것이 승)
        - normalized: (year, 정규화BIZ, 정규화DETAIL) → (PLAN_ID, BIZ, DETAIL)    (먼저 들어온 것이 승)
        - by_year:    year → [(BIZ, DETAIL, 정규화BIZ, 정규화DETAIL, PLAN_ID), ...] (삽입 순서 유지)
        - by_plan_id: PLAN_ID → {YEAR: (BIZ, DETAIL)} (연도별 먼저 들어온 것) - 대응표 검증·DB 이름 표시용

        existing_plan_data를 제자리에서 수정(같은 키의 값 변경 등)한 경우에는
        이 메서드를 직접 다시 호출해야 합니다. (통째로 대입하거나 건수가 바뀌면 자동 재생성)
        """
        exact: Dict[Tuple, Any] = {}
        normalized: Dict[Tuple, Any] = {}
        by_year: Dict[Any, List[Tuple[str, str, str, str, Any]]] = {}
        by_plan_id: Dict[str, Dict[Any, Tuple[str, str]]] = {}

        for (db_year, db_biz, db_detail), plan_id in self._existing_plan_data.items():
            db_norm_biz = normalize_for_matching(db_biz)
            db_norm_detail = normalize_for_matching(db_detail)
            exact.setdefault((db_year, db_biz.strip(), db_detail.strip()), (plan_id, db_biz, db_detail))
            normalized.setdefault((db_year, db_norm_biz, db_norm_detail), (plan_id, db_biz, db_detail))
            by_year.setdefault(db_year, []).append(
                (db_biz, db_detail, db_norm_biz, db_norm_detail, plan_id)
            )
            if plan_id:
                by_plan_id.setdefault(str(plan_id).strip(), {}).setdefault(db_year, (db_biz, db_detail))

        self._match_index = {
            'exact': exact,
            'normalized': normalized,
            'by_year': by_year,
            'by_plan_id': by_plan_id,
            'source': self._existing_plan_data,
            'size': len(self._existing_plan_data),
        }

    def get_index(self) -> Dict[str, Any]:
        """매칭 인덱스 반환 (없거나 원본 dict가 바뀌었으면 재생성)"""
        index = self._match_index
        if (index is None
                or index['source'] is not self._existing_plan_data
                or index['size'] != len(self._existing_plan_data)):
            self.build_index()
            index = self._match_index
        return index

    # ------------------------------------------------------------------
    # 대응표
    # ------------------------------------------------------------------
    @property
    def mapping(self) -> Dict[Tuple[Any, str, str], str]:
        """대응표 {mapping_key(연도, 세부사업명, 내역사업명): PLAN_ID}"""
        return self._mapping

    def set_mapping(self, mapping: Dict[Tuple[Any, str, str], str]) -> None:
        """대응표 지정 (키는 mapping_key 형식이어야 함). None/빈 dict면 대응표 없음"""
        self._mapping = dict(mapping or {})
        self._warned_mapping_ids = set()

    def _lookup_mapping(self, year, biz_name: str, detail_biz_name: str, index) -> Optional[MatchResult]:
        """대응표 조회 → MatchResult 또는 None (없음/DB 목록에 없는 PLAN_ID)"""
        if not self._mapping:
            return None
        plan_id = self._mapping.get(mapping_key(year, biz_name, detail_biz_name))
        if not plan_id:
            return None
        db_years = index['by_plan_id'].get(plan_id, {})
        if self._existing_plan_data and year not in db_years:
            # DB 목록이 있는데 그 PLAN_ID가 없거나 다른 연도 사업이면 대응표가 틀렸거나 오래된 것 → 일반 매칭으로
            if (year, plan_id) not in self._warned_mapping_ids:
                self._warned_mapping_ids.add((year, plan_id))
                if db_years:
                    where = (f"DB에는 {', '.join(str(y) for y in sorted(db_years, key=str))}년 사업으로 "
                             f"등록되어 있어 {year}년 행에는 쓰지 않습니다")
                else:
                    where = "DB 사업 목록에 없어 무시합니다"
                logger.warning(f"⚠️ 대응표의 PLAN_ID {plan_id}: {where} "
                               f"({year}, '{biz_name}' / '{detail_biz_name}') - 대응표를 확인하세요")
            return None
        db_biz, db_detail = db_years.get(year, ('', ''))
        return _result(plan_id, 100, REASON_MAPPING, db_biz, db_detail)

    # ------------------------------------------------------------------
    # 매칭
    # ------------------------------------------------------------------
    def find_best_match(self, year, biz_name, detail_biz_name, threshold=80):
        """
        스마트 매칭 - find_match 결과를 예전 형식으로 반환

        Returns:
            (plan_id, score, reason) 또는 (None, 0, None)
        """
        return self.find_match(year, biz_name, detail_biz_name, threshold).as_tuple()

    def find_match(self, year, biz_name, detail_biz_name, threshold=80) -> MatchResult:
        """
        다단계 매칭 → MatchResult (상태·DB 쪽 이름 포함)

        매칭 순서:
        0. 대응표 (사람이 확인한 짝)
        1. 완전 일치 (YEAR + BIZ_NM + DETAIL_BIZ_NM)
        2. 정규화 후 완전 일치
        3. BIZ_NM ↔ DETAIL_BIZ_NM 교차 매칭 / DETAIL만 일치 / BIZ만 일치
        4. 유사도 기반 매칭 (threshold 이상)
        5. 단일 필드 높은 유사도 매칭
        """
        if not biz_name and not detail_biz_name:
            return _NO_MATCH

        # 입력 정규화
        biz_name = (biz_name or "").strip()
        detail_biz_name = (detail_biz_name or "").strip()
        norm_biz = normalize_for_matching(biz_name)
        norm_detail = normalize_for_matching(detail_biz_name)

        index = self.get_index()

        # 0단계: 대응표
        mapped = self._lookup_mapping(year, biz_name, detail_biz_name, index)
        if mapped:
            return mapped

        # 1단계: 완전 일치 (원본 텍스트) - dict 조회
        hit = index['exact'].get((year, biz_name, detail_biz_name), _MISSING)
        if hit is not _MISSING:
            return _result(hit[0], 100, "완전일치", hit[1], hit[2])

        # 2단계: 정규화 후 완전 일치 - 정규화 키 조회
        hit = index['normalized'].get((year, norm_biz, norm_detail), _MISSING)
        if hit is not _MISSING:
            return _result(hit[0], 99, "정규화일치", hit[1], hit[2])

        # 같은 연도 후보만 (DB 삽입 순서 유지, 정규화 값은 미리 계산됨)
        candidates = index['by_year'].get(year, ())

        # 3단계: 교차 매칭 (BIZ ↔ DETAIL 서로 바뀐 경우)
        for db_biz, db_detail, db_norm_biz, db_norm_detail, plan_id in candidates:
            # BIZ와 DETAIL이 서로 바뀐 경우
            if norm_biz == db_norm_detail and norm_detail == db_norm_biz:
                return _result(plan_id, 98, "교차일치", db_biz, db_detail)
            # DETAIL만 일치하는 경우 (BIZ가 비어있거나 다를 때)
            if norm_detail == db_norm_detail and norm_detail:
                return _result(plan_id, 95, "DETAIL일치", db_biz, db_detail)
            # BIZ만 높은 일치 (DETAIL이 없거나 다를 때)
            if norm_biz == db_norm_biz and norm_biz and not norm_detail:
                return _result(plan_id, 93, "BIZ일치", db_biz, db_detail)

        # 4단계: 유사도 기반 매칭 (fuzzywuzzy)
        best_score = 0
        best_plan_id = None
        best_reason = None
        best_names = ('', '')

        for db_biz, db_detail, db_norm_biz, db_norm_detail, plan_id in candidates:
            # 유사도 계산
            biz_sim = fuzz.token_sort_ratio(biz_name, db_biz) if biz_name and db_biz else 0
            detail_sim = fuzz.token_sort_ratio(detail_biz_name, db_detail) if detail_biz_name and db_detail else 0

            # 정규화 버전으로도 비교
            norm_biz_sim = fuzz.ratio(norm_biz, db_norm_biz) if norm_biz and db_norm_biz else 0
            norm_detail_sim = fuzz.ratio(norm_detail, db_norm_detail) if norm_detail and db_norm_detail else 0

            # 더 높은 점수 사용
            biz_final = max(biz_sim, norm_biz_sim)
            detail_final = max(detail_sim, norm_detail_sim)

            # 둘 다 threshold 이상이면 매칭
            if biz_final >= threshold and detail_final >= threshold:
                combined_score = int((biz_final + detail_final) / 2)
                if combined_score > best_score:
                    best_score = combined_score
                    best_plan_id = plan_id
                    best_reason = f"유사도(BIZ:{biz_final}+DETAIL:{detail_final})={combined_score}"
                    best_names = (db_biz, db_detail)

            # DETAIL만 매우 높은 유사도 (90% 이상)
            elif detail_final >= 90 and detail_biz_name:
                if detail_final > best_score:
                    best_score = detail_final
                    best_plan_id = plan_id
                    best_reason = f"DETAIL고유사도({detail_final})"
                    best_names = (db_biz, db_detail)

        if best_plan_id and best_score >= threshold:
            return _result(best_plan_id, best_score, best_reason, *best_names)

        return _NO_MATCH


def duplicate_plan_id_groups(plan_data_records: List[Dict]) -> Dict[str, List[Dict]]:
    """TEMP_가 아닌 PLAN_ID별로 사업 레코드를 묶어 2건 이상인 것만 반환 (처음 등장 순서 유지)"""
    by_plan_id: Dict[str, List[Dict]] = {}
    for plan_data in plan_data_records:
        plan_id = plan_data.get('PLAN_ID')
        if not plan_id or str(plan_id).startswith('TEMP_'):
            continue
        by_plan_id.setdefault(plan_id, []).append(plan_data)
    return {plan_id: records for plan_id, records in by_plan_id.items() if len(records) >= 2}
