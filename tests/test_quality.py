"""점검 리포트(normalization.quality) 테스트 - 각 CODE가 나오는 최소 입력, 페이지 범위, 사업별 건수, CSV 헤더"""
import csv
from collections import Counter

import pytest

from normalization.quality import (ISSUE_COLUMNS, SUMMARY_COLUMNS, compress_pages, guess_table_kinds)

BUDGET_TABLE = {'data': [['사업명(사업비)', '구분', '2023년 실적', '2024년 계획'],
                         ['사업', '정부', '100', '200']]}
SCHEDULE_TABLE = {'data': [['추진일정', '과제명', '세부내용'], ['1/4분기', '• 과제 공고', "'24.1월~3월"]]}
PERF_TABLE = {'data': [['기술이전', '', '', ''], ['기술지도', '기술이전', '건수', '기술료'], ['1', '2', '0', '3']]}


def overview(page, biz, detail, tables=()):
    return {'page_number': page, 'category': 'overview', 'sub_project': detail,
            'full_text': f"『보건복지부』\n세부사업명 {biz}\n내역사업명 {detail}\n",
            'tables': [{'data': [['세부사업명', biz], ['내역사업명', detail]]}] + list(tables)}


def page(num, category, tables, text=''):
    return {'page_number': num, 'category': category, 'sub_project': None, 'full_text': text, 'tables': tables}


def full_project(start, biz, detail):
    """개요 + 성과 + 계획(일정·예산) 3페이지 - 점검 문제가 없는 사업"""
    return [overview(start, biz, detail),
            page(start + 1, 'performance', [PERF_TABLE], "① 대표성과\n○ 열 글자가 넘는 대표 성과 설명입니다"),
            page(start + 2, 'plan', [SCHEDULE_TABLE, BUDGET_TABLE])]


def run(n, pages, year=2024):
    assert n.normalize({'metadata': {'document_year': year}, 'pages': pages})
    n.save_to_csv()
    return read(n.output_dir / "quality_summary.csv"), read(n.output_dir / "quality_issues.csv")


def read(path):
    with open(path, encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def codes(issues):
    return Counter(i['CODE'] for i in issues)


# ----------------------------------------------------------------------
# 순수 함수
# ----------------------------------------------------------------------
@pytest.mark.parametrize('header, kinds', [
    ('사업명(사업비) 구분 2023년 실적', {'budget'}),
    ('구분 2023 실적 2024 계획', {'budget'}),
    ('예산 현황', {'budget'}),
    ('추진일정 과제명 세부내용', {'schedule'}),
    ('1/4분기', {'schedule'}),
    ('특허성과 논문성과', {'performance'}),
    ('기술료', {'performance'}),
    ('학위배출 박사 석사', {'performance'}),
    ('세부사업명 바이오', set()),
    ('추진실적 특허', {'performance'}),   # '추진'만으로는 일정 표로 보지 않음 (classify_table보다 좁게)
    ('추진계획 추진체계', set()),
    ('일정 특허', {'schedule', 'performance'}),
])
def test_guess_table_kinds(header, kinds):
    assert guess_table_kinds(header) == kinds


def test_compress_pages():
    assert compress_pages([20, 12, 13, 14, 15, 13]) == '12-15, 20'
    assert compress_pages([3]) == '3'
    assert compress_pages([]) == ''
    assert compress_pages([1, 3, 4, 6]) == '1, 3-4, 6'


# ----------------------------------------------------------------------
# 정상 문서 → 문제 없음, 사업별 요약
# ----------------------------------------------------------------------
def test_clean_document_has_no_issues_and_summary(make_normalizer):
    n = make_normalizer(2024)
    summary, issues = run(n, full_project(1, '바이오', '사업 A') + full_project(4, '바이오', '사업 B'))
    assert issues == []
    assert [(s['NUM'], s['PAGES'], s['BUDGET_ROWS'], s['SCHEDULE_ROWS'], s['PERFORMANCE_ROWS'],
             s['ACHIEVEMENT_ROWS'], s['ISSUES'], s['MATCH_STATUS']) for s in summary] == [
        ('1', '1-3', '2', '1', '3', '1', '0', '미매칭'),
        ('2', '4-6', '2', '1', '3', '1', '0', '미매칭'),
    ]
    assert summary[0]['DOCUMENT'] == '2024년도_테스트'


def test_csv_headers_even_when_empty(make_normalizer):
    n = make_normalizer(2024)
    n.save_to_csv()
    for name, columns in (("quality_summary.csv", SUMMARY_COLUMNS), ("quality_issues.csv", ISSUE_COLUMNS)):
        with open(n.output_dir / name, encoding='utf-8-sig', newline='') as f:
            assert list(csv.reader(f)) == [columns]


def test_rows_counted_per_project_even_with_shared_plan_id(make_normalizer):
    n = make_normalizer(2024)
    n.existing_plan_data = {(2024, '바이오', '공통내역'): 'PX'}
    pages = full_project(1, '바이오', '공통내역') + [
        overview(4, '다른세부', '공통 내역'),           # DETAIL일치 → 같은 PX
        page(5, 'plan', [BUDGET_TABLE])]
    summary, issues = run(n, pages)
    assert [s['PLAN_ID'] for s in summary] == ['PX', 'PX']
    # PLAN_ID가 같아도 사업별로 직접 만든 행 수
    assert [(s['BUDGET_ROWS'], s['SCHEDULE_ROWS'], s['PERFORMANCE_ROWS']) for s in summary] == [
        ('2', '1', '3'), ('2', '0', '0')]
    assert [s['MATCH_STATUS'] for s in summary] == ['확정', '추정']
    c = codes(issues)
    assert c['DUPLICATE_PLAN_ID'] == 2 and c['MATCH_TENTATIVE'] == 1
    assert c['NO_SCHEDULE'] == 1 and c['NO_PERFORMANCE'] == 1
    second = [i for i in issues if i['BIZ_NM'] == summary[1]['BIZ_NM']]
    assert int(summary[1]['ISSUES']) == len(second) == 4


# ----------------------------------------------------------------------
# 코드별 최소 입력
# ----------------------------------------------------------------------
def test_page_error(make_normalizer, monkeypatch):
    n = make_normalizer(2024)
    original = n._normalize_page

    def flaky(p):
        if p['page_number'] == 2:
            raise RuntimeError("테스트용 오류")
        return original(p)

    monkeypatch.setattr(n, '_normalize_page', flaky)
    _, issues = run(n, full_project(1, '바이오', '사업 A'))
    errors = [i for i in issues if i['CODE'] == 'PAGE_ERROR']
    assert len(errors) == 1
    assert (errors[0]['SEVERITY'], errors[0]['PAGE'], errors[0]['PLAN_ID']) == ('오류', '2', 'TEMP_2024_0001')
    assert '테스트용 오류' in errors[0]['MESSAGE']
    assert issues[0]['CODE'] == 'PAGE_ERROR'    # 오류가 맨 앞


def test_no_year(tmp_path, caplog):
    from normalize_government_standard import GovernmentStandardNormalizer
    n = GovernmentStandardNormalizer(str(tmp_path / "연도없음.json"), str(tmp_path / "out"))
    with caplog.at_level('ERROR'):
        assert n.normalize({'pages': full_project(1, '바이오', '사업 A')})
        assert n.normalize({'pages': []})   # 같은 문서 두 번 → 문제는 1건
    n.save_to_csv()
    issues = read(n.output_dir / "quality_issues.csv")
    assert codes(issues)['NO_YEAR'] == 1
    assert sum('문서 연도를 알 수 없음' in r.getMessage() for r in caplog.records) == 2
    # 동작은 그대로 (실적 연도 -1)
    assert {p['PERFORMANCE_YEAR'] for p in n.data['performances']} == {-1}


def test_missing_kinds_and_overview(make_normalizer):
    n = make_normalizer(2024)
    pages = [page(1, 'plan', [], "세부사업명 바이오\n내역사업명 사업 A\n")]   # 개요 없이 등록된 사업
    _, issues = run(n, pages)
    assert codes(issues) == Counter({'NO_BUDGET': 1, 'NO_SCHEDULE': 1, 'NO_PERFORMANCE': 1, 'NO_OVERVIEW': 1})
    assert {i['SEVERITY'] for i in issues} == {'확인'}


def test_table_unread_on_overview_and_plan_pages(make_normalizer):
    n = make_normalizer(2024)
    pages = full_project(1, '바이오', '사업 A')
    pages[0] = overview(1, '바이오', '사업 A', tables=[BUDGET_TABLE])        # 개요 페이지의 사업비 표
    pages[2] = page(3, 'plan', [SCHEDULE_TABLE, BUDGET_TABLE, PERF_TABLE])  # plan 페이지의 성과 표
    _, issues = run(n, pages)
    unread = [i for i in issues if i['CODE'] == 'TABLE_UNREAD']
    assert [(i['PAGE'], i['TABLE_INDEX']) for i in unread] == [('1', '1'), ('3', '2')]
    assert '예산 표로 보이나 읽지 않음' in unread[0]['MESSAGE'] and '사업명(사업비)' in unread[0]['MESSAGE']
    assert '성과 표로 보이나 읽지 않음' in unread[1]['MESSAGE']


def test_table_unread_when_read_as_other_kind(make_normalizer):
    n = make_normalizer(2024)
    pages = full_project(1, '바이오', '사업 A')
    pages[1] = page(2, 'performance', [PERF_TABLE, SCHEDULE_TABLE])   # 성과 페이지의 일정 표 → 성과로 읽힘
    _, issues = run(n, pages)
    unread = [i for i in issues if i['CODE'] == 'TABLE_UNREAD']
    assert len(unread) == 1 and '일정 표로 보이나 성과 표로 처리됨' in unread[0]['MESSAGE']
    assert codes(issues)['TABLE_EMPTY'] == 0    # UNREAD와 중복 기록하지 않음


def test_table_empty(make_normalizer):
    n = make_normalizer(2024)
    pages = full_project(1, '바이오', '사업 A')
    empty_budget = {'data': [['사업비', '구분'], ['정부', '100']]}       # 연도 열이 없어 0건
    unknown = {'data': [['비고', '내용'], ['a', 'b']]}                     # 성과 페이지라 성과로 읽었지만 0건
    pages[1]['tables'].append(unknown)
    pages[2]['tables'].append(empty_budget)
    _, issues = run(n, pages)
    empty = [(i['SEVERITY'], i['PAGE'], i['TABLE_INDEX']) for i in issues if i['CODE'] == 'TABLE_EMPTY']
    assert empty == [('확인', '3', '2'), ('참고', '2', '1')]


def test_page_unclassified(make_normalizer):
    n = make_normalizer(2024)
    pages = full_project(1, '바이오', '사업 A') + [page(4, None, [{'data': [['비고'], ['x']]}]),
                                                 page(5, 'etc', [])]          # 표가 없으면 기록 안 함
    _, issues = run(n, pages)
    rows = [i for i in issues if i['CODE'] == 'PAGE_UNCLASSIFIED']
    assert [(i['PAGE'], i['PLAN_ID']) for i in rows] == [('4', 'TEMP_2024_0001')]


def test_match_none_only_when_db_loaded(make_normalizer):
    n = make_normalizer(2024)
    _, issues = run(n, full_project(1, '바이오', '사업 A'))
    assert codes(issues)['MATCH_NONE'] == 0                  # DB 목록 없음 → 기록 안 함

    n = make_normalizer(2024)
    n.existing_plan_data = {(2024, '무관', '무관'): 'P1'}
    _, issues = run(n, full_project(1, '바이오', '사업 A'))
    none = [i for i in issues if i['CODE'] == 'MATCH_NONE']
    assert len(none) == 1 and none[0]['SEVERITY'] == '참고'


def test_pages_before_first_project_per_document(make_normalizer):
    n = make_normalizer(2024)
    n.set_document('문서A')
    pages = [page(1, None, []), page(2, 'plan', [SCHEDULE_TABLE]), page(4, None, [])] + full_project(5, '바', '가')
    assert n.normalize({'metadata': {'document_year': 2024}, 'pages': pages})
    rows_after_a = {k: len(v) for k, v in n.data.items()}
    # 문서B: 사업명 없는 페이지 2개(표지·일정 표) → 사업 페이지
    n.set_document('문서B')
    assert n.normalize({'metadata': {'document_year': 2024}, 'pages': [
        page(1, None, []), page(2, 'plan', [SCHEDULE_TABLE, BUDGET_TABLE])] + full_project(3, '다른', '나')})
    n.save_to_csv()

    # 문서B 앞 2페이지는 문서A의 사업(TEMP_2024_0001)에 붙지 않음
    a_rows = {k: sum(1 for r in v if r.get('PLAN_ID') == 'TEMP_2024_0001')
              for k, v in n.data.items() if k not in ('plan_data', 'raw_data')}
    assert a_rows == {k: rows_after_a[k] for k in a_rows}
    issues = read(n.output_dir / "quality_issues.csv")
    before = [(i['DOCUMENT'], i['PAGE'], i['MESSAGE']) for i in issues if i['CODE'] == 'PAGES_BEFORE_FIRST_PROJECT']
    assert [(d, p) for d, p, _ in before] == [('문서A', '1'), ('문서B', '1')]
    assert '1-2, 4' in before[0][2] and '1-2' in before[1][2]
    summary = read(n.output_dir / "quality_summary.csv")
    assert [(s['DOCUMENT'], s['PAGES']) for s in summary] == [('문서A', '5-7'), ('문서B', '3-5')]
