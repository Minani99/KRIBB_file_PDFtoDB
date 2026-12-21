"""대응표(plan_id_mapping.csv) - 사람이 확인한 "PDF 사업명 ↔ PLAN_ID" 짝

- 컬럼: YEAR, BIZ_NM, DETAIL_BIZ_NM, PLAN_ID, NOTE
  BIZ_NM/DETAIL_BIZ_NM은 PDF에서 읽힌 이름(매칭에 넘기는 값). 그 뒤의 다른 컬럼은 읽을 때 무시
  → matching_review.csv의 행을 그대로 복사해 붙여넣어도 됨
- read_mapping: 파일 → {matching.mapping_key: PLAN_ID}. 인코딩은 utf-8-sig 먼저, 실패하면 cp949(엑셀 저장 파일)
  파일 없음/헤더만/필수 컬럼 없음/YEAR 숫자 아님/PLAN_ID 빈칸/키 중복은 예외 없이 경고 후 건너뜀
- confirm_from_review: matching_review.csv의 '추정' 행 중 고른 것을 대응표 끝에 추가
  (이미 있는 키는 건너뜀, 기존 파일의 인코딩·줄바꿈·내용 보존)

명령행:
    python -m normalization.mapping confirm <matching_review.csv> [--mapping 파일] [--all | --plan-id ID ...]
    --all/--plan-id 둘 다 없으면 추정 행 목록만 번호와 함께 보여 주고 아무것도 쓰지 않음
"""
import argparse
import csv
import io
import logging
import sys
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

from .matching import STATUS_TENTATIVE, mapping_key
from .text_utils import read_text_utf8_or_cp949

logger = logging.getLogger(__name__)

MAPPING_COLUMNS = ['YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM', 'PLAN_ID', 'NOTE']
_REQUIRED = ('YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM', 'PLAN_ID')
_read_text = read_text_utf8_or_cp949


def _parse_year(value: str) -> Optional[int]:
    """'2024' / '2024.0'(엑셀) → 2024, 그 외 None"""
    value = (value or '').strip()
    try:
        return int(value)
    except ValueError:
        try:
            number = float(value)
        except ValueError:
            return None
        return int(number) if number.is_integer() else None


def read_mapping(path) -> Dict[Tuple, str]:
    """대응표 파일 → {mapping_key(연도, 세부사업명, 내역사업명): PLAN_ID} (문제 행은 경고 후 건너뜀)"""
    if not path:
        return {}
    path = Path(path)
    if not path.exists():
        logger.warning(f"⚠️ 대응표 파일 없음 - 대응표 없이 매칭합니다: {path}")
        return {}
    try:
        text, encoding = _read_text(path)
    except (OSError, UnicodeDecodeError) as e:
        logger.warning(f"⚠️ 대응표 파일을 읽을 수 없어 무시합니다 ({path}): {e}")
        return {}

    reader = csv.DictReader(io.StringIO(text, newline=''))
    header = [(h or '').strip() for h in (reader.fieldnames or [])]
    missing = [c for c in _REQUIRED if c not in header]
    if missing:
        if header:
            logger.warning(f"⚠️ 대응표에 필수 컬럼 {missing}이 없어 무시합니다: {path} (헤더: {header})")
        return {}
    reader.fieldnames = header  # 앞뒤 공백 제거한 헤더 사용

    mapping: Dict[Tuple, str] = {}
    first_line: Dict[Tuple, int] = {}
    skipped = 0
    for line_no, row in enumerate(reader, start=2):
        values = {k: (v or '').strip() for k, v in row.items() if k}
        if not any(values.get(c) for c in _REQUIRED):
            continue  # 빈 행
        year = _parse_year(values.get('YEAR', ''))
        plan_id = values.get('PLAN_ID', '')
        biz, detail = values.get('BIZ_NM', ''), values.get('DETAIL_BIZ_NM', '')
        problem = None
        if year is None:
            problem = f"YEAR가 숫자가 아님({values.get('YEAR', '')!r})"
        elif not plan_id:
            problem = "PLAN_ID 빈칸"
        elif not biz and not detail:
            problem = "BIZ_NM/DETAIL_BIZ_NM 모두 빈칸"
        if problem:
            skipped += 1
            logger.warning(f"⚠️ 대응표 {path.name} {line_no}행 무시: {problem}")
            continue

        key = mapping_key(year, biz, detail)
        if key in mapping:
            if mapping[key] != plan_id:
                logger.warning(f"⚠️ 대응표 {path.name} {line_no}행: 같은 사업이 {first_line[key]}행과 다른 PLAN_ID"
                               f"({mapping[key]} / {plan_id}) - 앞의 {first_line[key]}행을 사용합니다")
            continue
        mapping[key] = plan_id
        first_line[key] = line_no

    logger.info(f"📒 대응표 로드: {len(mapping)}건 ({path.name}, {encoding}"
                f"{f', 무시 {skipped}행' if skipped else ''})")
    return mapping


# ----------------------------------------------------------------------
# 검토 파일의 추정 행 → 대응표에 추가
# ----------------------------------------------------------------------
def read_review_rows(review_file) -> List[Dict[str, str]]:
    """matching_review.csv의 모든 행 (utf-8-sig/cp949)"""
    text, _ = _read_text(Path(review_file))
    return [{(k or '').strip(): (v or '').strip() for k, v in row.items()}
            for row in csv.DictReader(io.StringIO(text, newline=''))]


def tentative_rows(review_rows: Iterable[Dict[str, str]]) -> List[Dict[str, str]]:
    """대응표에 넣을 수 있는 행: 상태가 '추정'이고 PLAN_ID가 실제 값(TEMP_ 아님)"""
    return [r for r in review_rows
            if r.get('MATCH_STATUS') == STATUS_TENTATIVE
            and r.get('PLAN_ID') and not r['PLAN_ID'].startswith('TEMP_')]


def append_mapping_rows(mapping_file, rows: List[Dict[str, str]]) -> int:
    """
    대응표 끝에 행 추가 → 실제로 추가한 건수
    - 파일이 없거나 비어 있으면 헤더(MAPPING_COLUMNS)와 함께 utf-8-sig로 새로 만듦
    - 있으면 그 파일의 인코딩·줄바꿈·컬럼 순서를 그대로 따름. 이미 있는 키(정규화 기준)는 건너뜀
    """
    path = Path(mapping_file)
    text, encoding = ('', 'utf-8-sig')
    if path.exists():
        text, encoding = _read_text(path)
    newline = '\r\n' if '\r\n' in text or not text else '\n'

    header = next(csv.reader(io.StringIO(text, newline='')), None) if text.strip() else None
    header = [h.strip() for h in header] if header else None
    if header and [c for c in _REQUIRED if c not in header]:
        raise ValueError(f"대응표 헤더에 필수 컬럼이 없습니다: {header}")
    existing = read_mapping(path) if header else {}

    new_rows = []
    for row in rows:
        year = _parse_year(row.get('YEAR', ''))
        if year is None:
            continue
        key = mapping_key(year, row.get('BIZ_NM'), row.get('DETAIL_BIZ_NM'))
        if key in existing:
            continue
        existing[key] = row['PLAN_ID']
        new_rows.append(row)
    if not new_rows:
        return 0

    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=header or MAPPING_COLUMNS, extrasaction='ignore',
                            lineterminator=newline)
    if not header:
        writer.writeheader()
    writer.writerows(new_rows)
    addition = out.getvalue()
    if text and not text.endswith(('\n', '\r')):
        addition = newline + addition

    try:
        data = addition.encode(encoding)
    except UnicodeEncodeError as e:
        raise ValueError(f"대응표가 {encoding}로 저장되어 있어 일부 글자를 쓸 수 없습니다. "
                         f"엑셀에서 'CSV UTF-8'로 다시 저장한 뒤 실행하세요: {e}") from e
    if encoding == 'utf-8-sig' and text:
        data = addition.encode('utf-8')  # 이미 BOM이 있는 파일 뒤에 붙일 때는 BOM 없이
    with open(path, 'ab') as f:
        f.write(data)
    return len(new_rows)


def confirm_from_review(review_file, mapping_file, plan_ids: Optional[Iterable[str]] = None,
                        select_all: bool = False, out=print) -> int:
    """
    matching_review.csv의 추정 행을 대응표에 추가 → 추가 건수
    select_all도 plan_ids도 없으면 목록만 출력하고 0 반환(아무것도 쓰지 않음)
    """
    candidates = tentative_rows(read_review_rows(review_file))
    if not select_all and not plan_ids:
        existing = read_mapping(mapping_file) if Path(mapping_file).exists() else {}
        out(f"추정 매칭 {len(candidates)}건 (대응표에 넣으려면 --all 또는 --plan-id ID ...):")
        for i, r in enumerate(candidates, 1):
            year = _parse_year(r.get('YEAR', ''))
            done = ' [이미 대응표에 있음]' if mapping_key(year, r.get('BIZ_NM'), r.get('DETAIL_BIZ_NM')) in existing else ''
            out(f"  {i:3d}. [{r.get('PLAN_ID')}] {r.get('YEAR')} '{r.get('BIZ_NM')}' / '{r.get('DETAIL_BIZ_NM')}'"
                f"  ← DB: '{r.get('DB_BIZ_NM', '')}' / '{r.get('DB_DETAIL_BIZ_NM', '')}'"
                f"  ({r.get('MATCH_REASON', '')}){done}")
        return 0

    if select_all:
        selected = candidates
    else:
        wanted = [p.strip() for p in plan_ids if p and p.strip()]
        selected = [r for r in candidates if r['PLAN_ID'] in wanted]
        unknown = sorted(set(wanted) - {r['PLAN_ID'] for r in selected})
        if unknown:
            out(f"⚠️ 추정 행에 없는 PLAN_ID (건너뜀): {', '.join(unknown)}")

    to_add = []
    for r in selected:
        note = f"검토 확인 (원래 {r.get('MATCH_REASON', '')} {r.get('MATCH_SCORE', '')}점)".strip()
        to_add.append({**{c: r.get(c, '') for c in MAPPING_COLUMNS}, 'NOTE': r.get('NOTE') or note})
    added = append_mapping_rows(mapping_file, to_add)
    out(f"대응표에 {added}건 추가 (선택 {len(selected)}건, 이미 있어 건너뜀 {len(selected) - added}건): {mapping_file}")
    return added


def _default_mapping_file() -> Path:
    try:
        from config import PLAN_ID_MAPPING_FILE  # 저장소 루트에서 실행할 때
        return Path(PLAN_ID_MAPPING_FILE)
    except ImportError:
        return Path.cwd() / 'plan_id_mapping.csv'


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog='python -m normalization.mapping',
                                     description='대응표(plan_id_mapping.csv) 관리')
    sub = parser.add_subparsers(dest='command', required=True)
    confirm = sub.add_parser('confirm', help='matching_review.csv의 추정 매칭을 대응표에 추가')
    confirm.add_argument('review_file', help='matching_review.csv 경로')
    confirm.add_argument('--mapping', help='대응표 파일 (기본: config.PLAN_ID_MAPPING_FILE)')
    group = confirm.add_mutually_exclusive_group()
    group.add_argument('--all', action='store_true', help='추정 행 전부 추가')
    group.add_argument('--plan-id', nargs='+', metavar='ID', help='이 PLAN_ID의 추정 행만 추가')
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.WARNING, format='%(levelname)s - %(message)s')
    mapping_file = Path(args.mapping) if args.mapping else _default_mapping_file()
    try:
        confirm_from_review(args.review_file, mapping_file, args.plan_id, args.all)
    except (OSError, ValueError, UnicodeDecodeError) as e:
        print(f"❌ {e}")
        return 1
    return 0


if __name__ == '__main__':
    for _stream in (sys.stdout, sys.stderr):
        if hasattr(_stream, 'reconfigure'):
            try:
                _stream.reconfigure(encoding='utf-8', errors='replace')
            except (ValueError, OSError):
                pass
    sys.exit(main())
