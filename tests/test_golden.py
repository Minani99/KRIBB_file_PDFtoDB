"""정답 기준(골든) 테스트 - tests/golden/<케이스>/ 를 자동으로 찾아 정규화 결과를 expected/와 비교

케이스 만들기: python tools/make_golden.py <PDF 또는 JSON> <케이스이름> (tests/golden/README.md 참고)
"""
import pytest

from tools.golden_case import compare_dirs, find_cases, quiet_logging, run_case

CASES = find_cases()


def test_golden_cases_exist():
    assert CASES, "tests/golden/ 에 케이스가 하나도 없음"


@pytest.mark.parametrize('case_dir', CASES, ids=[c.name for c in CASES])
def test_golden_case(case_dir, tmp_path):
    quiet_logging()
    run_case(case_dir, tmp_path)
    problems = compare_dirs(case_dir / 'expected', tmp_path)
    assert not problems, f"골든 케이스 '{case_dir.name}'의 결과가 expected/와 다름:\n" + '\n'.join(problems)
