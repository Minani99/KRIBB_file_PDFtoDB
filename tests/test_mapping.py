"""대응표(plan_id_mapping.csv) 테스트 - 읽기, 매칭 우선순위, confirm 도구"""
import csv
import logging

from normalization import mapping as mapping_mod
from normalization.mapping import confirm_from_review, read_mapping
from normalization.matching import STATUS_CONFIRMED, STATUS_TENTATIVE, mapping_key
from normalize_government_standard import GovernmentStandardNormalizer

HEADER = 'YEAR,BIZ_NM,DETAIL_BIZ_NM,PLAN_ID,NOTE\n'
DB = {
    (2024, '바이오의료기술개발', '뇌과학 원천기술'): 'P1',
    (2024, '신약 개발(R&D)', '임상 지원'): 'P2',
    (2024, 'A사업', '공통내역'): 'P3',
}


def _write(path, text, encoding='utf-8-sig'):
    path.write_bytes(text.encode(encoding))
    return path


def _normalizer(tmp_path, mapping_file=None, db=None):
    n = GovernmentStandardNormalizer(str(tmp_path / "2024년도_테스트.json"), str(tmp_path / "out"),
                                     mapping_file=mapping_file)
    if db is not None:
        n.existing_plan_data = dict(db)
    return n


def _overview_page(page_number, biz, detail):
    return {'page_number': page_number, 'category': 'overview', 'sub_project': detail,
            'full_text': f"『보건복지부』\n세부사업명 {biz}\n내역사업명 {detail}\n",
            'tables': [{'data': [['세부사업명', biz], ['내역사업명', detail]]}]}


# ----------------------------------------------------------------------
# 읽기
# ----------------------------------------------------------------------
def test_read_mapping_normalized_key(tmp_path):
    f = _write(tmp_path / "m.csv", HEADER + "2024,바이오·의료(R&D),(임상) 뇌과학,PX,메모\n")
    mapping = read_mapping(f)
    assert mapping == {mapping_key(2024, '바이오의료 R&D', '임상뇌과학'): 'PX'}
    # 띄어쓰기·특수문자가 달라도 같은 키
    assert mapping_key(2024, ' 바이오 의료(R&D) ', '「임상」 뇌과학') in mapping


def test_read_mapping_cp949_file(tmp_path):
    f = _write(tmp_path / "m.csv", HEADER + "2024,바이오의료,뇌과학,PX,엑셀 저장\n", encoding='cp949')
    assert read_mapping(f) == {mapping_key(2024, '바이오의료', '뇌과학'): 'PX'}


def test_read_mapping_bad_rows_ignored(tmp_path, caplog):
    f = _write(tmp_path / "m.csv", HEADER
               + "abc,사업A,내역A,P1,\n"          # YEAR 숫자 아님
               + "2024,사업B,내역B,,\n"           # PLAN_ID 빈칸
               + ",,,,\n"                         # 빈 행
               + "2024,,,P9,\n"                   # 이름 없음
               + "2024.0,사업C,내역C, PC ,\n"     # 엑셀식 연도, PLAN_ID 공백
               + "2024,사업C,내역 C,PD,\n"        # 같은 키(정규화) 다른 PLAN_ID → 경고, 첫 행 사용
               + "2024,사업C,내역C,PC,\n"         # 같은 키 같은 PLAN_ID → 조용히 무시
               + "2024,사업E,내역E,PE,메모,추가컬럼\n")  # 뒤 컬럼 무시
    with caplog.at_level(logging.WARNING):
        mapping = read_mapping(f)
    assert mapping == {mapping_key(2024, '사업C', '내역C'): 'PC', mapping_key(2024, '사업E', '내역E'): 'PE'}
    messages = ' '.join(r.getMessage() for r in caplog.records)
    assert 'YEAR가 숫자가 아님' in messages and 'PLAN_ID 빈칸' in messages
    assert '다른 PLAN_ID' in messages and 'PD' in messages


def test_read_mapping_missing_or_empty_or_wrong_header(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        assert read_mapping(tmp_path / "없음.csv") == {}
        assert read_mapping(_write(tmp_path / "h.csv", HEADER)) == {}
        assert read_mapping(_write(tmp_path / "e.csv", "")) == {}
        assert read_mapping(_write(tmp_path / "w.csv", "연도,이름\n2024,x\n")) == {}
        assert read_mapping(None) == {}
    messages = ' '.join(r.getMessage() for r in caplog.records)
    assert '대응표 파일 없음' in messages and '필수 컬럼' in messages


# ----------------------------------------------------------------------
# 매칭 우선순위
# ----------------------------------------------------------------------
def test_mapping_has_priority_over_exact_match(tmp_path):
    f = _write(tmp_path / "m.csv", HEADER + "2024,바이오의료기술개발,뇌과학 원천기술,P2,\n")
    n = _normalizer(tmp_path, f, DB)
    result = n.matcher.find_match(2024, '바이오의료기술개발', '뇌과학 원천기술')
    assert result.as_tuple() == ('P2', 100, '대응표')
    assert result.status == STATUS_CONFIRMED
    assert (result.db_biz, result.db_detail) == ('신약 개발(R&D)', '임상 지원')   # DB에서 P2의 이름
    # 다른 연도는 대응표 대상 아님
    assert n.matcher.find_match(2023, '바이오의료기술개발', '뇌과학 원천기술').plan_id is None


def test_mapping_plan_id_not_in_db_is_ignored(tmp_path, caplog):
    f = _write(tmp_path / "m.csv", HEADER + "2024,다른 세부사업,공통 내역,P_GONE,\n")
    n = _normalizer(tmp_path, f, DB)
    with caplog.at_level(logging.WARNING):
        first = n.matcher.find_match(2024, '다른 세부사업', '공통 내역')
        n.matcher.find_match(2024, '다른 세부사업', '공통 내역')
    # 대응표 행은 버리고 일반 매칭으로
    assert first.as_tuple() == ('P3', 95, 'DETAIL일치')
    assert first.status == STATUS_TENTATIVE
    warnings = [r for r in caplog.records if 'P_GONE' in r.getMessage()]
    assert len(warnings) == 1   # 경고는 1번만


def test_mapping_trusted_without_db(tmp_path):
    f = _write(tmp_path / "m.csv", HEADER + "2024,바이오,사업 A,REAL_1,\n")
    n = _normalizer(tmp_path, f)
    assert n.normalize({'metadata': {'document_year': 2024}, 'pages': [
        _overview_page(1, '바이오', '사업 A'), _overview_page(2, '바이오', '사업 B')]})
    records = n.data['plan_data']
    assert [r['PLAN_ID'] for r in records] == ['REAL_1', 'TEMP_2024_0002']
    assert records[0]['_match_status'] == STATUS_CONFIRMED
    assert records[0]['_match_reason'] == '대응표'
    assert (records[0]['_db_biz'], records[0]['_db_detail']) == ('', '')   # DB가 없으면 이름 없음


# ----------------------------------------------------------------------
# confirm 도구
# ----------------------------------------------------------------------
def _make_review(tmp_path):
    """DETAIL일치(추정) 1건, 완전일치(확정) 1건, 미매칭 1건이 있는 matching_review.csv"""
    n = _normalizer(tmp_path, None, DB)
    assert n.normalize({'metadata': {'document_year': 2024}, 'pages': [
        _overview_page(1, '바이오의료기술개발', '뇌과학 원천기술'),
        _overview_page(2, '다른 세부사업', '공통 내역'),
        _overview_page(3, '없는 사업', '없는 내역'),
    ]})
    n.save_to_csv()
    return n.output_dir / "matching_review.csv"


def _rows(path, encoding='utf-8-sig'):
    with open(path, encoding=encoding, newline='') as f:
        return list(csv.DictReader(f))


def test_confirm_list_only_writes_nothing(tmp_path):
    review = _make_review(tmp_path)
    mapping_file = _write(tmp_path / "m.csv", HEADER)
    before = mapping_file.read_bytes()
    lines = []
    assert confirm_from_review(review, mapping_file, out=lines.append) == 0
    assert mapping_file.read_bytes() == before
    assert '추정 매칭 1건' in lines[0]
    assert 'P3' in lines[1] and '공통 내역' in lines[1]


def test_confirm_plan_id_adds_and_skips_duplicates(tmp_path):
    review = _make_review(tmp_path)
    mapping_file = _write(tmp_path / "m.csv", HEADER + "2024,기존,기존내역,P0,\n")
    out = []
    assert confirm_from_review(review, mapping_file, plan_ids=['P3', 'NOPE'], out=out.append) == 1
    rows = _rows(mapping_file)
    assert [(r['YEAR'], r['BIZ_NM'], r['DETAIL_BIZ_NM'], r['PLAN_ID']) for r in rows] == [
        ('2024', '기존', '기존내역', 'P0'), ('2024', '다른 세부사업', '공통 내역', 'P3')]
    assert 'DETAIL일치' in rows[1]['NOTE']
    assert any('NOPE' in line for line in out)
    # 다시 실행하면 이미 있으므로 0건
    assert confirm_from_review(review, mapping_file, select_all=True, out=lambda _: None) == 0
    assert len(_rows(mapping_file)) == 2

    # 다시 정규화하면 대응표로 확정
    n = _normalizer(tmp_path, mapping_file, DB)
    tables = [{'data': [['세부사업명', '다른 세부사업'], ['내역사업명', '공통 내역']]}]
    n._process_sub_project('', tables)
    record = n.data['plan_data'][0]
    assert (record['PLAN_ID'], record['_match_reason'], record['_match_status']) == ('P3', '대응표', STATUS_CONFIRMED)


def test_confirm_all_creates_file_and_excludes_unmatched(tmp_path):
    review = _make_review(tmp_path)
    mapping_file = tmp_path / "new" / "m.csv"
    mapping_file.parent.mkdir()
    assert confirm_from_review(review, mapping_file, select_all=True, out=lambda _: None) == 1
    assert mapping_file.read_bytes().startswith(b'\xef\xbb\xbfYEAR,BIZ_NM')
    assert [r['PLAN_ID'] for r in _rows(mapping_file)] == ['P3']   # 확정·미매칭(TEMP_) 행은 대상 아님


def test_confirm_preserves_cp949_file(tmp_path):
    review = _make_review(tmp_path)
    original = (HEADER + "2024,기존,기존내역,P0,메모").replace('\n', '\r\n')   # 끝 줄바꿈 없음
    mapping_file = _write(tmp_path / "m.csv", original, encoding='cp949')
    assert confirm_from_review(review, mapping_file, select_all=True, out=lambda _: None) == 1
    raw = mapping_file.read_bytes()
    assert raw.startswith(original.encode('cp949'))     # 기존 내용 그대로
    text = raw.decode('cp949')
    assert text.endswith('\r\n') and '\r\n2024,다른 세부사업,공통 내역,P3,' in text
    assert len(read_mapping(mapping_file)) == 2


def test_confirm_cli(tmp_path, capsys):
    review = _make_review(tmp_path)
    mapping_file = _write(tmp_path / "m.csv", HEADER)
    assert mapping_mod.main(['confirm', str(review), '--mapping', str(mapping_file)]) == 0
    assert len(_rows(mapping_file)) == 0
    assert mapping_mod.main(['confirm', str(review), '--mapping', str(mapping_file), '--plan-id', 'P3']) == 0
    assert [r['PLAN_ID'] for r in _rows(mapping_file)] == ['P3']
    assert '1건 추가' in capsys.readouterr().out


def test_mapping_plan_id_of_other_year_is_ignored(tmp_path, caplog):
    db = dict(DB)
    db[(2023, '옛 사업', '옛 내역')] = 'P_2023'
    db[(2023, '두 해 사업', '내역')] = 'P_BOTH'
    db[(2024, '두 해 사업', '내역')] = 'P_BOTH'
    f = _write(tmp_path / "m.csv", HEADER
               + "2024,다른 세부사업,공통 내역,P_2023,\n"    # 2023년 사업의 PLAN_ID를 2024년 행에
               + "2024,아무 세부,아무 내역,P_BOTH,\n")        # 여러 연도 중 2024가 있으면 통과
    n = _normalizer(tmp_path, f, db)
    with caplog.at_level(logging.WARNING):
        wrong_year = n.matcher.find_match(2024, '다른 세부사업', '공통 내역')
    assert wrong_year.as_tuple() == ('P3', 95, 'DETAIL일치')       # 대응표 행 무시 → 일반 매칭
    assert any('P_2023' in r.getMessage() and 'DB에는 2023년 사업으로 등록' in r.getMessage()
               for r in caplog.records)
    ok = n.matcher.find_match(2024, '아무 세부', '아무 내역')
    assert (ok.plan_id, ok.reason, ok.db_biz) == ('P_BOTH', '대응표', '두 해 사업')
