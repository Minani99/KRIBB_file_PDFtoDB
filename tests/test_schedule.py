"""일정 정규화(_normalize_schedule_data) 테스트"""
import pytest


@pytest.fixture
def normalizer(make_normalizer):
    n = make_normalizer(2024)
    n.current_context['sub_project_id'] = 1
    n.plan_id_mapping[1] = 'P1'
    return n


def _one(records):
    assert len(records) == 1
    r = records[0]
    return r['SCHEDULE_YEAR'], r['QUARTER'], r['START_DATE'], r['END_DATE']


def test_pattern1_short_year_with_month(normalizer):
    recs = normalizer._normalize_schedule_data('1/4분기', '• 과제 공고 및 선정', "'24.1월~3월", 0)
    assert _one(recs) == (2024, '1월~3월', '2024-01-01', '2024-03-31')
    assert recs[0]['PLAN_ID'] == 'P1'
    assert recs[0]['TASK_NAME'] == '과제 공고 및 선정'


def test_pattern2_month_range(normalizer):
    recs = normalizer._normalize_schedule_data('연중', '• 성과 관리', '4월 ~ 12월', 0)
    assert _one(recs) == (2024, '4월~12월', '2024-04-01', '2024-12-31')


def test_pattern3_dotted(normalizer):
    recs = normalizer._normalize_schedule_data('연중', '• 점검', '2023.3~11', 0)
    assert _one(recs) == (2023, '3월~11월', '2023-03-01', '2023-11-30')


def test_pattern4_single_month(normalizer):
    recs = normalizer._normalize_schedule_data('2/4분기', '• 수행', '24년 2월', 0)
    assert _one(recs) == (2024, '2월~2월', '2024-02-01', '2024-02-29')


def test_quarter_range_fallback(normalizer):
    recs = normalizer._normalize_schedule_data('2/4분기 ~ 3/4분기', '• 연구 수행', '연중 수행', 0)
    assert [(r['QUARTER'], r['START_DATE'], r['END_DATE']) for r in recs] == [
        ('2/4분기', '2024-04-01', '2024-06-30'),
        ('3/4분기', '2024-07-01', '2024-09-30'),
    ]


def test_invalid_month_falls_back_without_error(normalizer):
    # 'IF 12.5~15'를 2012년 5~15월로 오인하던 문제: 예외 없이 분기 로직으로 넘어가야 함
    recs = normalizer._normalize_schedule_data('1/4분기', '• 과제 공고 및 선정', 'IF 12.5~15 수준 달성', 0)
    assert _one(recs) == (2024, '1/4분기', '2024-01-01', '2024-03-31')


def test_invalid_month_without_quarter_is_all_year(normalizer):
    recs = normalizer._normalize_schedule_data('기타', '• 성과', '13월~14월', 0)
    assert _one(recs) == (2024, '연중', '2024-01-01', '2024-12-31')


def test_header_rows_skipped(normalizer):
    assert normalizer._normalize_schedule_data('구분', '추진계획', '세부일정', 0) == []
