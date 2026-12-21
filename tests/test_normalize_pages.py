"""normalize() 페이지 단위 동작 테스트 (오류 격리, 중복 사업 방지, 중복 PLAN_ID 경고)"""
import logging


def _overview_page(page_number, biz, detail):
    return {
        'page_number': page_number,
        'category': 'overview',
        'sub_project': detail,
        'full_text': f"『보건복지부』\n(1) 사업개요\n세부사업명 {biz}\n내역사업명 {detail}\n",
        'tables': [{'data': [['세부사업명', biz], ['내역사업명', detail], ['사업성격', '연구개발']]}],
    }


def _plan_page(page_number, detail_text):
    return {
        'page_number': page_number,
        'category': 'plan',
        'sub_project': None,
        'full_text': '(3) 2024년도 추진계획',
        'tables': [{'data': [['추진일정', '과제명', '세부내용'],
                             ['1/4분기', '• 과제 공고', detail_text]]}],
    }


def test_page_error_is_isolated(make_normalizer, monkeypatch):
    n = make_normalizer(2024)
    original = n._normalize_page

    def flaky(page):
        if page['page_number'] == 2:
            raise RuntimeError("테스트용 오류")
        return original(page)

    monkeypatch.setattr(n, '_normalize_page', flaky)
    json_data = {'metadata': {'document_year': 2024}, 'pages': [
        _overview_page(1, '바이오(R&D)', '사업 A'),
        _plan_page(2, "'24.1월~3월"),
        _overview_page(3, '바이오(R&D)', '사업 B'),
        _plan_page(4, "'24.4월~6월"),
    ]}
    assert n.normalize(json_data) is True
    assert [p['BIZ_NM'] for p in n.data['plan_data']] == ['사업 A', '사업 B']
    assert n.validation_stats['errors'] == [(2, '테스트용 오류')]
    assert [s['QUARTER'] for s in n.data['schedules']] == ['4월~6월']


def test_crash_text_does_not_stop_document(make_normalizer):
    n = make_normalizer(2024)
    json_data = {'metadata': {'document_year': 2024}, 'pages': [
        _overview_page(1, '바이오(R&D)', '사업 A'),
        _plan_page(2, 'IF 12.5~15 수준 달성'),
        _overview_page(3, '바이오(R&D)', '사업 B'),
        _plan_page(4, "'24.4월~6월"),
    ]}
    assert n.normalize(json_data) is True
    assert n.validation_stats['errors'] == []
    assert len(n.data['plan_data']) == 2
    assert [s['QUARTER'] for s in n.data['schedules']] == ['1/4분기', '4월~6월']


def test_repeated_overview_table_does_not_duplicate_project(make_normalizer):
    n = make_normalizer(2024)
    # 괄호가 있어 _process_overview가 이름을 정리(_clean_text)하면 BIZ_NM 비교로는 재사용이 안 되던 경우
    json_data = {'metadata': {'document_year': 2024}, 'pages': [
        _overview_page(1, '바이오·의료(R&D)', '(임상) 뇌과학'),
        _plan_page(2, "'24.1월~3월"),
        _overview_page(3, '바이오·의료(R&D)', '(임상) 뇌과학'),
    ]}
    assert n.normalize(json_data) is True
    assert len(n.data['plan_data']) == 1


def test_duplicate_plan_id_warning(make_normalizer, caplog):
    n = make_normalizer(2024)
    n.existing_plan_data = {(2024, '바이오', '공통내역'): 'PLAN_X'}
    json_data = {'metadata': {'document_year': 2024}, 'pages': [
        _overview_page(1, '바이오', '공통내역'),
        _overview_page(2, '다른세부', '공통 내역'),  # DETAIL일치로 같은 PLAN_ID
    ]}
    with caplog.at_level(logging.WARNING):
        assert n.normalize(json_data) is True
    assert [p['PLAN_ID'] for p in n.data['plan_data']] == ['PLAN_X', 'PLAN_X']
    assert any('PLAN_X' in r.getMessage() and '2건' in r.getMessage() for r in caplog.records)
