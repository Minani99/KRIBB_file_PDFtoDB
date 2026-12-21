"""사업비 표 정규화(normalization.budget) 테스트 - 순수 함수 직접 호출"""
from normalization.budget import budget_type_key, normalize_budget_rows, parse_year_columns

HEADER = ['사업명', '구분', '2023년\n실적', '2024년\n계획', '2025\n계획']


def _by_year(records):
    return {(r['BUDGET_YEAR'], r['CATEGORY']): r for r in records}


def test_parse_year_columns_reads_year_and_category():
    assert parse_year_columns(HEADER) == {2: (2023, '실적'), 3: (2024, '계획'), 4: (2025, '계획')}


def test_year_without_keyword_defaults_to_plan():
    assert parse_year_columns(['구분', '2024']) == {1: (2024, '계획')}


def test_budget_type_key():
    assert budget_type_key('정부') == 'gov'
    assert budget_type_key('국비') == 'gov'
    assert budget_type_key('민간') == 'private'
    assert budget_type_key('지방비') == 'local'
    assert budget_type_key('기타(기금)') == 'etc'


def test_sources_are_summed_per_year_and_subtotal_skipped():
    rows = [
        HEADER,
        ['A', '정부', '1,000', '1,200', '-'],
        ['A', '민간', '300', '0', ''],
        ['A', '지방비', '50', '60', 'nan'],
        ['A', '기타(기금)', '5백만원', 'abc', '7'],
        ['A', '소계', '9999', '9999', '9999'],
        ['', '', '', '', ''],
    ]
    records = normalize_budget_rows(rows, 'P1')
    assert [(r['BUDGET_YEAR'], r['CATEGORY']) for r in records] == [(2023, '실적'), (2024, '계획'), (2025, '계획')]
    by_year = _by_year(records)

    r2023 = by_year[(2023, '실적')]
    assert r2023 == {
        'PLAN_ID': 'P1', 'BUDGET_YEAR': 2023, 'CATEGORY': '실적',
        'TOTAL_AMOUNT': 1355.0, 'GOV_AMOUNT': 1000.0, 'PRIVATE_AMOUNT': 300.0,
        'LOCAL_AMOUNT': 50.0, 'ETC_AMOUNT': 5.0, 'PERFORM_PRC': 1355.0, 'PLAN_PRC': None,
    }

    # 0, '-', 숫자 아님은 건너뜀 → 해당 재원은 None
    r2024 = by_year[(2024, '계획')]
    assert (r2024['TOTAL_AMOUNT'], r2024['GOV_AMOUNT'], r2024['PRIVATE_AMOUNT'],
            r2024['LOCAL_AMOUNT'], r2024['ETC_AMOUNT']) == (1260.0, 1200.0, None, 60.0, None)
    assert (r2024['PERFORM_PRC'], r2024['PLAN_PRC']) == (None, 1260.0)

    assert by_year[(2025, '계획')]['ETC_AMOUNT'] == 7.0


def test_without_gubun_header_uses_third_column():
    rows = [['x', 'y', 'z', '2024 실적'],
            ['a', 'b', '국비', '10'],
            ['a', 'b', '기타', '2.5']]
    records = normalize_budget_rows(rows, 'P9')
    assert len(records) == 1
    assert (records[0]['GOV_AMOUNT'], records[0]['ETC_AMOUNT'], records[0]['TOTAL_AMOUNT']) == (10.0, 2.5, 12.5)
    assert records[0]['PLAN_ID'] == 'P9'


def test_no_year_column_returns_empty():
    assert normalize_budget_rows([['구분', '합계'], ['정부', '100']], 'P1') == []


def test_too_few_rows_returns_empty():
    assert normalize_budget_rows([], 'P1') == []
    assert normalize_budget_rows([HEADER], 'P1') == []
