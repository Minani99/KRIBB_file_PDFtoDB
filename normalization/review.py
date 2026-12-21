"""매칭 검토 파일(matching_review.csv) - 사업별 매칭 상태와 적재 여부

- 사업 1건당 1행. 앞 5개 컬럼(YEAR, BIZ_NM, DETAIL_BIZ_NM, PLAN_ID, NOTE)은 대응표와 같은 순서·의미라
  맞는 행을 그대로 복사해 plan_id_mapping.csv에 붙여넣으면 다음 실행부터 '대응표'로 확정됨
  (BIZ_NM/DETAIL_BIZ_NM은 PDF에서 읽힌 원래 이름 = 매칭에 넘긴 값)
- LOAD: 적재 / 보류(추정 매칭) / 보류(같은 PLAN_ID에 추정 매칭 섞임) / 제외(미매칭)
  하위 테이블 행은 PLAN_ID로만 구분되므로, 한 PLAN_ID에 추정 매칭 사업이 하나라도 있으면 그 PLAN_ID 전체를 보류
- 적재 모듈(load_oracle_direct.py)은 read_held_plan_ids로 보류 PLAN_ID를 읽어 기본적으로 적재하지 않음
  (엑셀로 열어 저장해도 읽히도록 utf-8-sig → cp949. 파일이 있는데 읽을 수 없으면 ReviewFileError로
   적재를 멈춤 - 조용히 전부 적재하면 보류 안전장치가 꺼지므로)
"""
import csv
import io
import logging
from collections import Counter
from pathlib import Path
from typing import Dict, List, Optional, Set

from .matching import (STATUS_CONFIRMED, STATUS_TENTATIVE, STATUS_UNMATCHED, reason_group)
from .text_utils import read_text_utf8_or_cp949

logger = logging.getLogger(__name__)

REVIEW_FILE = 'matching_review.csv'
REVIEW_COLUMNS = ['YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM', 'PLAN_ID', 'NOTE',
                  'MATCH_STATUS', 'MATCH_SCORE', 'MATCH_REASON', 'DB_BIZ_NM', 'DB_DETAIL_BIZ_NM', 'LOAD']

LOAD_OK = '적재'
LOAD_HOLD_TENTATIVE = '보류(추정 매칭)'
LOAD_HOLD_MIXED = '보류(같은 PLAN_ID에 추정 매칭 섞임)'
LOAD_EXCLUDED = '제외(미매칭)'
_LOAD_ORDER = {LOAD_HOLD_TENTATIVE: 0, LOAD_HOLD_MIXED: 0, LOAD_EXCLUDED: 1, LOAD_OK: 2}

# 로그 요약에 보여 줄 사유 순서
REASON_ORDER = ['대응표', '완전일치', '정규화일치', '교차일치', 'DETAIL일치', 'BIZ일치',
                '유사도', 'DETAIL고유사도', STATUS_UNMATCHED]


def is_unmatched_plan_id(plan_id) -> bool:
    """PLAN_ID가 없거나 TEMP_(매칭 실패)인지"""
    return not plan_id or str(plan_id).startswith('TEMP_')


def tentative_plan_ids(plan_data: List[Dict]) -> Set[str]:
    """추정 매칭 사업이 하나라도 배정된 PLAN_ID 집합 (= 보류 대상)"""
    return {p['PLAN_ID'] for p in plan_data
            if p.get('_match_status') == STATUS_TENTATIVE and not is_unmatched_plan_id(p.get('PLAN_ID'))}


def load_decision(record: Dict, held: Set[str]) -> str:
    """사업 레코드 1건의 LOAD 값"""
    plan_id = record.get('PLAN_ID')
    if is_unmatched_plan_id(plan_id):
        return LOAD_EXCLUDED
    if record.get('_match_status') == STATUS_TENTATIVE:
        return LOAD_HOLD_TENTATIVE
    if plan_id in held:
        return LOAD_HOLD_MIXED
    return LOAD_OK


def build_review_rows(plan_data: List[Dict]) -> List[Dict]:
    """TB_PLAN_DATA 레코드 → 검토 행 (보류 → 제외 → 적재 순, 같은 그룹 안에서는 원래 순서)"""
    held = tentative_plan_ids(plan_data)
    rows = []
    for record in plan_data:
        src_biz = record.get('_src_biz')
        src_detail = record.get('_src_detail')
        rows.append({
            'YEAR': record.get('YEAR'),
            'BIZ_NM': src_biz if src_biz is not None else record.get('BIZ_NM', ''),
            'DETAIL_BIZ_NM': src_detail if src_detail is not None else record.get('DETAIL_BIZ_NM', ''),
            'PLAN_ID': record.get('PLAN_ID'),
            'NOTE': '',
            'MATCH_STATUS': record.get('_match_status', STATUS_UNMATCHED),
            'MATCH_SCORE': record.get('_match_score', 0),
            'MATCH_REASON': record.get('_match_reason') or '',
            'DB_BIZ_NM': record.get('_db_biz', ''),
            'DB_DETAIL_BIZ_NM': record.get('_db_detail', ''),
            'LOAD': load_decision(record, held),
        })
    return sorted(rows, key=lambda r: _LOAD_ORDER[r['LOAD']])


def match_counts(plan_data: List[Dict]) -> Dict[str, int]:
    """확정/추정/미매칭 건수와 보류 사업 수 {'확정': n, '추정': n, '미매칭': n, 'held': n}"""
    status = Counter(p.get('_match_status', STATUS_UNMATCHED) for p in plan_data)
    held = tentative_plan_ids(plan_data)
    return {
        STATUS_CONFIRMED: status.get(STATUS_CONFIRMED, 0),
        STATUS_TENTATIVE: status.get(STATUS_TENTATIVE, 0),
        STATUS_UNMATCHED: status.get(STATUS_UNMATCHED, 0),
        'held': sum(1 for p in plan_data if p.get('PLAN_ID') in held),
    }


def log_match_summary(plan_data: List[Dict]) -> None:
    """매칭 사유별·상태별 건수 로그 (+ 교차일치가 많으면 이름 방향 안내)"""
    if not plan_data:
        return
    reasons = Counter(reason_group(p.get('_match_reason')) for p in plan_data)
    counts = match_counts(plan_data)
    parts = [f"{name} {reasons[name]}" for name in REASON_ORDER if reasons.get(name)]
    parts += [f"{name} {n}" for name, n in reasons.items() if name not in REASON_ORDER]
    logger.info(f"🔎 매칭 사유별: {', '.join(parts)}")
    logger.info(f"🔎 매칭 상태: 확정 {counts[STATUS_CONFIRMED]}건 / 추정 {counts[STATUS_TENTATIVE]}건 / "
                f"미매칭 {counts[STATUS_UNMATCHED]}건 (적재 보류 사업 {counts['held']}건 → {REVIEW_FILE} 확인)")
    if reasons.get('교차일치', 0) > reasons.get('완전일치', 0) + reasons.get('정규화일치', 0):
        logger.info("ℹ️ 교차일치가 완전/정규화 일치보다 많음: DB의 BIZ_NM/DETAIL_BIZ_NM이 "
                    "PDF의 세부사업명/내역사업명과 반대 방향으로 저장된 것으로 보임")


def write_review(output_dir, plan_data: List[Dict]) -> Path:
    """matching_review.csv 저장 (0건이어도 헤더) + 로그 요약"""
    path = Path(output_dir) / REVIEW_FILE
    rows = build_review_rows(plan_data)
    with open(path, 'w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=REVIEW_COLUMNS, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)
    logger.info(f" {REVIEW_FILE} 저장 ({len(rows)}건)")
    log_match_summary(plan_data)
    return path


class ReviewFileError(ValueError):
    """matching_review.csv가 있는데 읽을 수 없음 (보류 목록을 알 수 없으니 적재하면 안 됨)"""


def read_held_plan_ids(csv_dir) -> Optional[Set[str]]:
    """
    matching_review.csv에서 LOAD가 '보류'인 PLAN_ID 집합

    Returns:
        보류 PLAN_ID 집합. 파일이 없으면 None (구버전 CSV - 호출 측이 경고 후 전부 적재)
    Raises:
        ReviewFileError: 파일이 있는데 인코딩을 알 수 없거나 PLAN_ID/LOAD 컬럼이 없음
    """
    path = Path(csv_dir) / REVIEW_FILE
    if not path.exists():
        return None
    advice = ("정규화를 다시 실행해 검토 파일을 새로 만들거나, 추정 매칭까지 모두 적재하려면 "
              "--include-tentative(화면에서는 '추정 매칭도 적재')를 사용하세요")
    try:
        text, _ = read_text_utf8_or_cp949(path)
    except (OSError, UnicodeDecodeError) as e:
        raise ReviewFileError(f"{path}를 읽을 수 없어 적재를 중단합니다 ({e}). {advice}") from e
    reader = csv.DictReader(io.StringIO(text, newline=''))
    header = [(h or '').strip() for h in (reader.fieldnames or [])]
    missing = [c for c in ('PLAN_ID', 'LOAD') if c not in header]
    if missing:
        raise ReviewFileError(f"{path}에 {'/'.join(missing)} 컬럼이 없어 보류 대상을 알 수 없으므로 "
                              f"적재를 중단합니다 (헤더: {header}). {advice}")
    reader.fieldnames = header
    return {(row.get('PLAN_ID') or '').strip() for row in reader
            if (row.get('LOAD') or '').strip().startswith('보류') and (row.get('PLAN_ID') or '').strip()}
