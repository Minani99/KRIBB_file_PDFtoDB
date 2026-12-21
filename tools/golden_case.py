"""정답 기준(골든) 케이스 실행·비교 - tests/test_golden.py와 tools/make_golden.py가 같이 씀

케이스 폴더(tests/golden/<케이스>/):
  input.json          1단계 추출 결과 (문서 연도는 metadata.document_year, 없으면 case.json의 document_year)
  db_plan_data.csv    (선택) 매칭용 가짜 DB 목록: YEAR,BIZ_NM,DETAIL_BIZ_NM,PLAN_ID
  plan_id_mapping.csv (선택) 대응표
  case.json           (선택) {"document_year": 2024}
  expected/           정답 CSV (EXPECTED_FILES)

raw_data.csv는 created_at(실행 시각) 때문에 비교하지 않음
"""
import csv
import json
import logging
from pathlib import Path
from typing import Dict, List

from normalization import GovernmentStandardNormalizer

EXPECTED_FILES = ['TB_PLAN_DATA.csv', 'TB_PLAN_BUDGET.csv', 'TB_PLAN_SCHEDULE.csv',
                  'TB_PLAN_PERFORMANCE.csv', 'TB_PLAN_ACHIEVEMENTS.csv',
                  'matching_review.csv', 'quality_summary.csv']
GOLDEN_DIR = Path(__file__).resolve().parent.parent / 'tests' / 'golden'


def find_cases(root: Path = GOLDEN_DIR) -> List[Path]:
    """input.json이 있는 케이스 폴더 목록 (이름순)"""
    if not root.exists():
        return []
    return sorted(p for p in root.iterdir() if p.is_dir() and (p / 'input.json').exists())


def _document_year(case_dir: Path, json_data: Dict) -> int:
    year = (json_data.get('metadata') or {}).get('document_year')
    case_file = case_dir / 'case.json'
    if not year and case_file.exists():
        year = json.loads(case_file.read_text(encoding='utf-8')).get('document_year')
    if not year:
        raise ValueError(f"{case_dir.name}: 문서 연도를 정할 수 없음 "
                         f"(input.json metadata.document_year 또는 case.json의 document_year 필요)")
    return int(year)


def read_db_plan_data(path: Path) -> Dict:
    """db_plan_data.csv → existing_plan_data {(YEAR, BIZ_NM, DETAIL_BIZ_NM): PLAN_ID} (DB 로드와 같은 정리)"""
    existing = {}
    with open(path, encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            key = (int(row['YEAR']), (row.get('BIZ_NM') or '').strip(), (row.get('DETAIL_BIZ_NM') or '').strip())
            existing[key] = (row.get('PLAN_ID') or '').strip() or None
    return existing


def run_case(case_dir, out_dir) -> GovernmentStandardNormalizer:
    """케이스 입력을 현재 코드로 정규화해 out_dir에 CSV를 씀"""
    case_dir, out_dir = Path(case_dir), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_data = json.loads((case_dir / 'input.json').read_text(encoding='utf-8'))
    year = _document_year(case_dir, json_data)
    json_data.setdefault('metadata', {})['document_year'] = year

    mapping_file = case_dir / 'plan_id_mapping.csv'
    normalizer = GovernmentStandardNormalizer(str(case_dir / 'input.json'), str(out_dir),
                                              mapping_file=mapping_file if mapping_file.exists() else None)
    normalizer.set_document(case_dir.name)
    db_file = case_dir / 'db_plan_data.csv'
    if db_file.exists():
        normalizer.existing_plan_data = read_db_plan_data(db_file)

    if not normalizer.normalize(json_data):
        raise RuntimeError(f"{case_dir.name}: 정규화 실패")
    normalizer.save_to_csv()
    return normalizer


def _read_rows(path: Path) -> List[List[str]]:
    with open(path, encoding='utf-8-sig', newline='') as f:
        # git 줄바꿈 변환(autocrlf)으로 셀 안의 줄바꿈이 \r\n이 될 수 있어 \n으로 통일
        return [[cell.replace('\r\n', '\n') for cell in row] for row in csv.reader(f)]


def compare_dirs(expected_dir, actual_dir, files=EXPECTED_FILES, max_per_file: int = 10) -> List[str]:
    """expected와 actual CSV를 파일별·행별로 비교 → 읽기 쉬운 차이 설명 목록 (같으면 빈 목록)"""
    expected_dir, actual_dir = Path(expected_dir), Path(actual_dir)
    problems = []
    for name in files:
        exp_path, act_path = expected_dir / name, actual_dir / name
        if not exp_path.exists():
            problems.append(f"[{name}] expected 파일 없음")
            continue
        if not act_path.exists():
            problems.append(f"[{name}] 결과 파일이 만들어지지 않음")
            continue
        exp, act = _read_rows(exp_path), _read_rows(act_path)
        if not exp or not act or exp[0] != act[0]:
            problems.append(f"[{name}] 헤더 다름\n    기대: {exp[:1]}\n    실제: {act[:1]}")
            continue
        header = exp[0]
        diffs = []
        if len(exp) != len(act):
            diffs.append(f"행 수 다름: 기대 {len(exp) - 1}행, 실제 {len(act) - 1}행")
        for i, (e, a) in enumerate(zip(exp[1:], act[1:]), start=1):
            if e != a:
                cols = [f"{header[j] if j < len(header) else j}: {e[j] if j < len(e) else '(없음)'!r} → "
                        f"{a[j] if j < len(a) else '(없음)'!r}"
                        for j in range(max(len(e), len(a)))
                        if (e[j] if j < len(e) else None) != (a[j] if j < len(a) else None)]
                diffs.append(f"{i}행: " + '; '.join(cols))
        for i in range(min(len(exp), len(act)), max(len(exp), len(act))):
            side, row = ('기대에만', exp[i]) if len(exp) > len(act) else ('실제에만', act[i])
            diffs.append(f"{i}행 {side} 있음: {row[:6]}")
        if diffs:
            shown = diffs[:max_per_file]
            more = f"\n    ... 외 {len(diffs) - max_per_file}건" if len(diffs) > max_per_file else ''
            problems.append(f"[{name}] {len(diffs)}건 다름\n    " + '\n    '.join(shown) + more)
    return problems


def quiet_logging():
    """골든 실행 중 정규화 로그를 줄임 (WARNING 이상만)"""
    logging.getLogger('normalization').setLevel(logging.WARNING)
