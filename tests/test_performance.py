"""성과 표·대표성과 정규화(normalization.performance) 테스트 - 순수 함수 직접 호출"""
from normalization.performance import (extract_key_achievements, extract_qualitative_achievements,
                                       normalize_performance_rows)

PATENT_PAPER = [
    ['특허성과', '', '', '', '논문성과', '', '', ''],
    ['국내', '', '국외', '', 'IF20', 'IF10', 'SCIE', '비SCIE'],
    ['출원', '등록', '출원', '등록', '', '', '', ''],
    ['3', '0', '-', '1,200', '2', '', '5', 'x'],
]


def _summary(records):
    return [(r['PERFORMANCE_TYPE'], r['CATEGORY'], r['VALUE'], r['UNIT']) for r in records]


def test_patent_and_paper_table():
    records = normalize_performance_rows(PATENT_PAPER, 'P1', 2023)
    # 0, '-', 빈칸, 숫자 아님('x')은 레코드를 만들지 않음. 쉼표는 제거 후 숫자로
    assert _summary(records) == [
        ('특허', '국내출원', 3.0, '건'),
        ('특허', '국외등록', 1200.0, '건'),
        ('논문', 'IF20이상', 2.0, '편'),
        ('논문', 'SCIE', 5.0, '편'),
    ]
    assert all(r['PLAN_ID'] == 'P1' and r['PERFORMANCE_YEAR'] == 2023 for r in records)
    assert records[0]['ORIGINAL_TEXT'] == str(PATENT_PAPER)[:4000]


def test_patent_table_needs_four_rows():
    assert normalize_performance_rows(PATENT_PAPER[:3], 'P1', 2023) == []


def test_tech_transfer_table():
    rows = [['기술이전', '', ''],
            ['기술지도', '기술이전', '건수', '기술료'],
            ['1', '0', '9', '12.5']]
    # 기술료는 4번째 열(인덱스 3), 기술이전 0건은 제외
    assert _summary(normalize_performance_rows(rows, 'P1', 2023)) == [
        ('기술이전', '기술지도', 1.0, '건'),
        ('기술이전', '기술료', 12.5, '백만원'),
    ]


def test_unknown_table_or_short_rows_returns_empty():
    assert normalize_performance_rows([['기타'], ['1']], 'P1', 2023) == []
    assert normalize_performance_rows([['특허성과 논문성과']], 'P1', 2023) == []


def test_key_achievements_split_and_short_items_skipped():
    text = ("(2) 2023년도 추진실적\n① 대표성과\n"
            "○ 첫 번째 대표 성과 설명 문장입니다\n○ 짧음\n○ 세 번째 대표 성과 설명 문장입니다\n② 기타 내용")
    records = extract_key_achievements(text, 'P1', 2023)
    # 10자 이하('짧음')는 빠지고, 순번은 실제로 담긴 순서(1, 2) - 건너뛴 항목 때문에 비지 않음
    assert [r['ACHIEVEMENT_ORDER'] for r in records] == [1, 2]
    # 첫 항목에도 '○' 접두가 남지 않음
    assert records[0]['DESCRIPTION'] == '첫 번째 대표 성과 설명 문장입니다'
    assert records[1]['DESCRIPTION'] == '세 번째 대표 성과 설명 문장입니다'
    assert all(r['PLAN_ID'] == 'P1' and r['ACHIEVEMENT_YEAR'] == 2023 for r in records)
    # ② 이후 내용은 포함되지 않음
    assert not any('기타 내용' in r['DESCRIPTION'] for r in records)


def test_key_achievements_without_section():
    assert extract_key_achievements('대표성과 섹션 없음', 'P1', 2023) == []


def test_qualitative_bullet_lines_only():
    text = "주요성과:\n• 신규과제 10건 선정 완료\n일반 설명 문장은 제외됨\n1) 기술이전 3건"
    records = extract_qualitative_achievements(text, 'P1', 2024)
    assert [r['ORIGINAL_TEXT'] for r in records] == ['• 신규과제 10건 선정 완료', '1) 기술이전 3건']
    assert all((r['PERFORMANCE_TYPE'], r['CATEGORY'], r['VALUE'], r['PERFORMANCE_YEAR'])
               == ('정성적실적', '추진실적', None, 2024) for r in records)


def test_qualitative_short_section_ignored():
    assert extract_qualitative_achievements('추진실적 짧음', 'P1', 2024) == []


def test_key_achievements_strip_bullet_even_without_newline_split():
    # 항목이 하나뿐이어도 '○' 접두 제거
    records = extract_key_achievements("① 대표성과\n○ 단 하나뿐인 대표 성과 설명 문장", 'P1', 2023)
    assert [(r['ACHIEVEMENT_ORDER'], r['DESCRIPTION']) for r in records] == [(1, '단 하나뿐인 대표 성과 설명 문장')]


def test_qualitative_same_line_matched_by_both_patterns_kept_once():
    # '○ 추진실적' 문단은 두 패턴에 모두 맞음 → 같은 줄이 2번 들어가면 안 됨 (처음 순서 유지)
    text = "○ 추진실적\n• 신규과제 10건 선정 완료\n- 기술이전 3건 달성"
    records = extract_qualitative_achievements(text, 'P1', 2024)
    assert [r['ORIGINAL_TEXT'] for r in records] == ['• 신규과제 10건 선정 완료', '- 기술이전 3건 달성']
