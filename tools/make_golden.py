#!/usr/bin/env python3
"""골든 케이스 만들기 - 현재 코드의 결과로 tests/golden/<케이스>/ 를 만듦 (expected는 검수 전 초안)

사용법:
    python tools/make_golden.py <PDF 또는 JSON> <케이스이름> [--db-csv 파일] [--mapping 파일] [--force]

- PDF를 주면 먼저 JSON으로 추출함 (extract_pdf_to_json)
- --db-csv: 매칭용 가짜 DB 목록 (YEAR,BIZ_NM,DETAIL_BIZ_NM,PLAN_ID) → db_plan_data.csv로 복사
- --mapping: 대응표 → plan_id_mapping.csv로 복사
- 문서 연도는 JSON metadata.document_year, 없으면 파일명의 20XX를 case.json에 적어 둠
만든 뒤에는 expected/의 CSV를 원문 PDF와 대조해 고치고 커밋하세요 (tests/golden/README.md)
"""
import argparse
import json
import re
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.golden_case import EXPECTED_FILES, GOLDEN_DIR, quiet_logging, run_case  # noqa: E402


def _to_json(source: Path, work_dir: Path) -> Path:
    """PDF면 JSON으로 추출, JSON이면 그대로"""
    if source.suffix.lower() != '.pdf':
        return source
    from extract_pdf_to_json import extract_pdf_to_json
    print(f"PDF 추출 중: {source.name}")
    if not extract_pdf_to_json(str(source), str(work_dir)):
        raise SystemExit(f"❌ PDF 추출 실패: {source}")
    return work_dir / f"{source.stem}.json"


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, 'reconfigure'):
            try:
                stream.reconfigure(encoding='utf-8', errors='replace')
            except (ValueError, OSError):
                pass
    parser = argparse.ArgumentParser(description='골든 테스트 케이스 만들기 (expected는 검수 전 초안)')
    parser.add_argument('source', help='PDF 또는 추출된 JSON')
    parser.add_argument('case', help='케이스 이름 (tests/golden/<케이스>)')
    parser.add_argument('--db-csv', help='매칭용 가짜 DB 목록 CSV (YEAR,BIZ_NM,DETAIL_BIZ_NM,PLAN_ID)')
    parser.add_argument('--mapping', help='대응표 CSV')
    parser.add_argument('--root', default=str(GOLDEN_DIR), help='골든 폴더 (기본 tests/golden)')
    parser.add_argument('--force', action='store_true', help='이미 있는 케이스를 덮어씀')
    args = parser.parse_args(argv)

    source = Path(args.source)
    if not source.exists():
        print(f"❌ 파일 없음: {source}")
        return 1
    if not re.fullmatch(r'[\w\-가-힣]+', args.case):
        print("❌ 케이스 이름은 글자·숫자·_·- 만 사용하세요")
        return 1
    case_dir = Path(args.root) / args.case
    if case_dir.exists():
        if not args.force:
            print(f"❌ 이미 있는 케이스: {case_dir} (덮어쓰려면 --force)")
            return 1
        shutil.rmtree(case_dir)

    quiet_logging()
    with tempfile.TemporaryDirectory() as tmp:
        json_path = _to_json(source, Path(tmp))
        case_dir.mkdir(parents=True)
        shutil.copyfile(json_path, case_dir / 'input.json')

    data = json.loads((case_dir / 'input.json').read_text(encoding='utf-8'))
    if not (data.get('metadata') or {}).get('document_year'):
        year = re.search(r'(20\d{2})', source.stem)
        if not year:
            print("❌ 문서 연도를 알 수 없습니다 (JSON metadata.document_year 또는 파일명의 20XX)")
            shutil.rmtree(case_dir)
            return 1
        (case_dir / 'case.json').write_text(json.dumps({'document_year': int(year.group(1))}), encoding='utf-8')
    if args.db_csv:
        shutil.copyfile(args.db_csv, case_dir / 'db_plan_data.csv')
    if args.mapping:
        shutil.copyfile(args.mapping, case_dir / 'plan_id_mapping.csv')

    with tempfile.TemporaryDirectory() as tmp:
        run_case(case_dir, tmp)
        expected = case_dir / 'expected'
        expected.mkdir()
        for name in EXPECTED_FILES:
            shutil.copyfile(Path(tmp) / name, expected / name)

    print(f"✅ 케이스 생성: {case_dir}")
    print("⚠️ expected/ 는 현재 코드의 결과(검수 전 초안)입니다. 원문 PDF와 대조해 틀린 값을 고친 뒤 커밋하세요.")
    print("   이후 'python -m pytest tests/test_golden.py'가 이 정답과 자동 비교합니다.")
    return 0


if __name__ == '__main__':
    sys.exit(main())
