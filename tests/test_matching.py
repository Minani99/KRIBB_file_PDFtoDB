"""PLAN_ID 매칭(_find_best_match / find_match) 테스트"""
import pytest

from normalization.matching import (STATUS_CONFIRMED, STATUS_TENTATIVE, STATUS_UNMATCHED, MatchResult,
                                    match_status)

DB = {
    (2024, '바이오의료기술개발', '뇌과학 원천기술'): 'P1',
    (2024, '신약 개발(R&D)', '임상 지원'): 'P2',
    (2024, 'A사업', '공통내역'): 'P3',
    (2024, '줄기세포재생', '세포치료제 실용화 연구'): 'P4',
    (2023, '바이오의료기술개발', '뇌과학 원천기술'): 'P0',
}


@pytest.fixture
def normalizer(make_normalizer):
    n = make_normalizer(2024)
    n.existing_plan_data = dict(DB)
    return n


def test_exact_match(normalizer):
    assert normalizer._find_best_match(2024, '바이오의료기술개발', '뇌과학 원천기술') == ('P1', 100, '완전일치')


def test_exact_match_strips_input(normalizer):
    assert normalizer._find_best_match(2024, '  바이오의료기술개발 ', '뇌과학 원천기술  ') == ('P1', 100, '완전일치')


def test_normalized_match(normalizer):
    # 괄호/공백 차이는 정규화 후 일치
    assert normalizer._find_best_match(2024, '신약개발 R&D', '임상지원') == ('P2', 99, '정규화일치')


def test_cross_match(normalizer):
    # 세부/내역이 서로 바뀐 경우
    assert normalizer._find_best_match(2024, '임상 지원', '신약 개발(R&D)') == ('P2', 98, '교차일치')


def test_detail_only_match(normalizer):
    assert normalizer._find_best_match(2024, '다른 세부사업', '공통 내역') == ('P3', 95, 'DETAIL일치')


def test_biz_only_match(normalizer):
    assert normalizer._find_best_match(2024, '줄기세포 재생', '') == ('P4', 93, 'BIZ일치')


def test_similarity_match(normalizer):
    plan_id, score, reason = normalizer._find_best_match(2024, '줄기세포재생', '세포치료제 실용화 연구사업')
    assert plan_id == 'P4'
    assert 80 <= score < 100
    assert reason.startswith('유사도')


def test_no_match(normalizer):
    assert normalizer._find_best_match(2024, '전혀 관계없는 이름', '무관한 과제') == (None, 0, None)


def test_empty_input(normalizer):
    assert normalizer._find_best_match(2024, '', '') == (None, 0, None)
    assert normalizer._find_best_match(2024, None, None) == (None, 0, None)


def test_year_must_match(normalizer):
    # 같은 이름이라도 연도가 다르면 해당 연도 PLAN_ID
    assert normalizer._find_best_match(2023, '바이오의료기술개발', '뇌과학 원천기술') == ('P0', 100, '완전일치')
    # DB에 없는 연도는 매칭 안 됨
    assert normalizer._find_best_match(2022, '바이오의료기술개발', '뇌과학 원천기술') == (None, 0, None)


def test_first_inserted_wins_on_tie(make_normalizer):
    n = make_normalizer(2024)
    n.existing_plan_data = {
        (2024, '바이오 의료', '내역 A'): 'FIRST',
        (2024, '바이오의료', '내역A'): 'SECOND',
    }
    # 정규화 키가 같으면 먼저 들어온 것이 승리
    assert n._find_best_match(2024, '바이오·의료', '내역 A') == ('FIRST', 99, '정규화일치')


def test_index_rebuilt_after_external_change(make_normalizer):
    n = make_normalizer(2024)
    n.existing_plan_data = {}
    assert n._find_best_match(2024, 'X사업', 'Y내역') == (None, 0, None)

    # 통째로 교체
    n.existing_plan_data = {(2024, 'X사업', 'Y내역'): 'NEW1'}
    assert n._find_best_match(2024, 'X사업', 'Y내역') == ('NEW1', 100, '완전일치')

    # 제자리에서 추가 (건수 변화 감지)
    n.existing_plan_data[(2024, 'Z사업', 'W내역')] = 'NEW2'
    assert n._find_best_match(2024, 'Z사업', 'W내역') == ('NEW2', 100, '완전일치')

    # 같은 키의 값만 바꾼 경우는 명시적으로 재생성
    n.existing_plan_data[(2024, 'Z사업', 'W내역')] = 'NEW3'
    n._build_match_index()
    assert n._find_best_match(2024, 'Z사업', 'W내역') == ('NEW3', 100, '완전일치')


# ----------------------------------------------------------------------
# 매칭 상태 (확정 / 추정 / 미매칭)
# ----------------------------------------------------------------------
@pytest.mark.parametrize('biz, detail, reason, status, db_names', [
    ('바이오의료기술개발', '뇌과학 원천기술', '완전일치', STATUS_CONFIRMED, ('바이오의료기술개발', '뇌과학 원천기술')),
    ('신약개발 R&D', '임상지원', '정규화일치', STATUS_CONFIRMED, ('신약 개발(R&D)', '임상 지원')),
    ('임상 지원', '신약 개발(R&D)', '교차일치', STATUS_CONFIRMED, ('신약 개발(R&D)', '임상 지원')),
    ('다른 세부사업', '공통 내역', 'DETAIL일치', STATUS_TENTATIVE, ('A사업', '공통내역')),
    ('줄기세포 재생', '', 'BIZ일치', STATUS_TENTATIVE, ('줄기세포재생', '세포치료제 실용화 연구')),
    ('줄기세포재생', '세포치료제 실용화 연구사업', '유사도', STATUS_TENTATIVE, ('줄기세포재생', '세포치료제 실용화 연구')),
    ('전혀 관계없는 이름', '무관한 과제', None, STATUS_UNMATCHED, ('', '')),
])
def test_match_status_by_reason(normalizer, biz, detail, reason, status, db_names):
    result = normalizer.matcher.find_match(2024, biz, detail)
    assert isinstance(result, MatchResult)
    assert (result.reason or '').startswith(reason or '') and (result.reason is None) == (reason is None)
    assert result.status == status
    assert (result.db_biz, result.db_detail) == db_names
    # find_best_match는 같은 결과를 예전 튜플로
    assert normalizer._find_best_match(2024, biz, detail) == result.as_tuple()


def test_detail_high_similarity_is_tentative(make_normalizer):
    n = make_normalizer(2024)
    n.existing_plan_data = {(2024, '완전히 다른 세부사업 이름', '유전체 정밀의료 플랫폼 구축'): 'P9'}
    result = n.matcher.find_match(2024, '관계없음', '유전체 정밀의료 플랫폼 구축사업')
    assert result.reason.startswith('DETAIL고유사도')
    assert result.status == STATUS_TENTATIVE
    assert result.db_detail == '유전체 정밀의료 플랫폼 구축'


def test_match_status_function():
    assert match_status(None, '완전일치') == STATUS_UNMATCHED   # DB의 PLAN_ID가 비어 있던 경우
    assert match_status('P1', '대응표') == STATUS_CONFIRMED
    assert match_status('P1', 'DETAIL고유사도(95)') == STATUS_TENTATIVE


def test_find_best_match_tuple_unchanged_without_mapping(normalizer):
    # 대응표가 없을 때 예전 반환값 그대로 (튜플 형식·값)
    assert normalizer._find_best_match(2024, '바이오의료기술개발', '뇌과학 원천기술') == ('P1', 100, '완전일치')
    assert normalizer._find_best_match(2024, '전혀 관계없는 이름', '무관한 과제') == (None, 0, None)
    assert normalizer._find_best_match(2024, None, None) == (None, 0, None)


def test_sub_project_record_stores_match_fields(normalizer):
    tables = [{'data': [['세부사업명', '다른 세부사업'], ['내역사업명', '공통 내역']]}]
    assert normalizer._process_sub_project('', tables)
    record = normalizer.data['plan_data'][0]
    assert record['PLAN_ID'] == 'P3'
    assert (record['_match_status'], record['_match_score'], record['_match_reason']) == (STATUS_TENTATIVE, 95, 'DETAIL일치')
    assert (record['_db_biz'], record['_db_detail']) == ('A사업', '공통내역')
