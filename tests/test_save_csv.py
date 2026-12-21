"""CSV 저장(save_to_csv) 테스트"""
import csv

from normalize_government_standard import GovernmentStandardNormalizer

TABLE_FILES = ["TB_PLAN_DATA.csv", "TB_PLAN_BUDGET.csv", "TB_PLAN_SCHEDULE.csv",
               "TB_PLAN_PERFORMANCE.csv", "TB_PLAN_ACHIEVEMENTS.csv"]


def _read(path):
    with open(path, encoding='utf-8-sig', newline='') as f:
        reader = csv.reader(f)
        rows = list(reader)
    return rows[0], rows[1:]


def test_empty_result_still_writes_all_csvs(make_normalizer):
    n = make_normalizer(2024)
    # 이전 실행의 오래된 CSV가 남아 있어도 덮어써야 함
    n.output_dir.mkdir(exist_ok=True)
    (n.output_dir / "TB_PLAN_BUDGET.csv").write_text("PLAN_ID\nOLD\n", encoding='utf-8-sig')

    n.save_to_csv()

    for name in TABLE_FILES + ["raw_data.csv"]:
        header, rows = _read(n.output_dir / name)
        assert header, name
        assert rows == [], name

    header, _ = _read(n.output_dir / "TB_PLAN_DATA.csv")
    assert header == GovernmentStandardNormalizer.PLAN_DATA_COLUMNS
    header, _ = _read(n.output_dir / "TB_PLAN_BUDGET.csv")
    assert header == GovernmentStandardNormalizer.BUDGET_COLUMNS


def test_plan_data_columns_match_record_keys(make_normalizer):
    n = make_normalizer(2024)
    tables = [{'data': [['세부사업명', '바이오(R&D)'], ['내역사업명', '뇌과학 원천']]}]
    assert n._process_sub_project('', tables)
    record = n.data['plan_data'][0]
    public_keys = [k for k in record if not k.startswith('_')]
    assert public_keys == GovernmentStandardNormalizer.PLAN_DATA_COLUMNS


def test_internal_keys_excluded_and_achievement_order_kept(make_normalizer):
    n = make_normalizer(2024)
    tables = [{'data': [['세부사업명', '바이오(R&D)'], ['내역사업명', '뇌과학 원천']]}]
    n._process_sub_project('', tables)
    text = ("(2) 2023년도 추진실적\n① 대표성과\n"
            "○ 첫 번째 대표 성과 설명 문장입니다\n○ 두 번째 대표 성과 설명 문장입니다\n")
    n.data['achievements'].extend(n._extract_key_achievements(text, 1))
    n.save_to_csv()

    header, rows = _read(n.output_dir / "TB_PLAN_DATA.csv")
    assert not any(h.startswith('_') for h in header)
    assert len(rows) == 1

    header, rows = _read(n.output_dir / "TB_PLAN_ACHIEVEMENTS.csv")
    assert header.index('ACHIEVEMENT_ORDER') == header.index('ACHIEVEMENT_YEAR') + 1
    orders = [r[header.index('ACHIEVEMENT_ORDER')] for r in rows]
    assert orders == ['1', '2']
