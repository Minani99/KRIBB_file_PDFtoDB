"""OracleDirectLoader 테스트 - 가짜(mock) 커넥션/커서 사용, 실제 DB 접속 없음"""
import csv
import logging
import re
from types import SimpleNamespace

import pytest

from load_oracle_direct import CHILD_TABLES, OracleDirectLoader

SPECS = {spec.table: spec for spec in CHILD_TABLES}
BUDGET = SPECS['TB_PLAN_BUDGET']
ACH = SPECS['TB_PLAN_ACHIEVEMENTS']


class FakeDB:
    """테이블별 (ID, PLAN_ID) 행과 실행된 SQL을 기록하는 가짜 DB"""

    def __init__(self, tables=None, batch_error_offsets=(), fail_insert=False,
                 plan_data_columns=('PLAN_ID', 'YEAR'), plan_data_rows=()):
        self.tables = {k: list(v) for k, v in (tables or {}).items()}
        self.batch_error_offsets = list(batch_error_offsets)
        self.fail_insert = fail_insert
        self.plan_data_columns = list(plan_data_columns)
        self.plan_data_rows = list(plan_data_rows)
        self.log = []          # (method, sql, params)
        self.inserted = {}     # table -> [bind tuple]
        self.commits = 0
        self.rollbacks = 0


class FakeCursor:
    def __init__(self, db: FakeDB):
        self.db = db
        self._result = []
        self.description = None
        self.rowcount = 0
        self._errors = []
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.closed = True
        return False

    def close(self):
        self.closed = True

    def execute(self, sql, params=None):
        self.db.log.append(('execute', ' '.join(sql.split()), params))
        m = re.match(r'\s*SELECT (\w+), PLAN_ID FROM (\w+)', sql)
        if m:
            self._result = list(self.db.tables.get(m.group(2), []))
            return
        if re.match(r'\s*SELECT PLAN_ID FROM TB_PLAN_DATA', sql):
            self._result = [(r[0],) for r in self.db.tables.get('TB_PLAN_DATA', [])]
            return
        if re.match(r'\s*SELECT \* FROM TB_PLAN_DATA', sql):
            self.description = [(c,) for c in self.db.plan_data_columns]
            self._result = list(self.db.plan_data_rows)
            return
        raise AssertionError(f"예상하지 못한 SQL: {sql}")

    def fetchall(self):
        return list(self._result)

    def executemany(self, sql, rows, batcherrors=False):
        flat = ' '.join(sql.split())
        self.db.log.append(('executemany', flat, list(rows)))
        if flat.startswith('DELETE'):
            table = flat.split()[2]
            plan_ids = {r[0] for r in rows}
            before = self.db.tables.get(table, [])
            kept = [r for r in before if r[1].strip() not in plan_ids]
            self.rowcount = len(before) - len(kept)
            self.db.tables[table] = kept
            return
        if flat.startswith('INSERT'):
            if self.db.fail_insert:
                raise RuntimeError("ORA-99999: 테스트 오류")
            table = flat.split()[2]
            self._errors = [SimpleNamespace(offset=i, message=f"ORA-00001: 중복 {i}")
                            for i in self.db.batch_error_offsets if i < len(rows)]
            bad = {e.offset for e in self._errors}
            ok_rows = [r for i, r in enumerate(rows) if i not in bad]
            self.db.inserted.setdefault(table, []).extend(ok_rows)
            self.rowcount = len(ok_rows)
            return
        raise AssertionError(f"예상하지 못한 SQL: {sql}")

    def getbatcherrors(self):
        return self._errors


class FakeConnection:
    def __init__(self, db: FakeDB):
        self.db = db

    def cursor(self):
        return FakeCursor(self.db)

    def commit(self):
        self.db.commits += 1

    def rollback(self):
        self.db.rollbacks += 1


def make_loader(tmp_path, write_db: FakeDB, read_db: FakeDB = None, replace=False, include_tentative=False):
    loader = OracleDirectLoader({'user': 'r', 'host': 'h'}, {'user': 'w', 'host': 'h'},
                                str(tmp_path), replace=replace, include_tentative=include_tentative)
    loader.db_manager_write = SimpleNamespace(connection=FakeConnection(write_db), close=lambda: None)
    loader.db_manager_read = SimpleNamespace(connection=FakeConnection(read_db or FakeDB()), close=lambda: None)
    return loader


def budget_row(plan_id, year='2024', gov='1,000'):
    return {'PLAN_ID': plan_id, 'BUDGET_YEAR': year, 'CATEGORY': '계획', 'TOTAL_AMOUNT': gov,
            'GOV_AMOUNT': gov, 'PRIVATE_AMOUNT': '', 'LOCAL_AMOUNT': '', 'ETC_AMOUNT': ''}


def test_temp_and_missing_plan_ids_excluded(tmp_path):
    db = FakeDB()
    loader = make_loader(tmp_path, db)
    result = loader._load_child_table(BUDGET, [
        budget_row('P1'), budget_row('TEMP_2024_0001'), budget_row(''), budget_row('P2', year=''),
    ])
    assert result['loaded'] == 1
    assert result['skipped_unmatched'] == 2
    assert result['skipped_invalid'] == 1
    rows = db.inserted['TB_PLAN_BUDGET']
    assert len(rows) == 1
    bud_id, plan_id, year, category, total, gov, private, local, etc = rows[0]
    assert plan_id == 'P1'.ljust(30)
    assert (year, category, total, gov, private) == (2024, '계획', 1000.0, 1000.0, None)
    assert db.commits == 1


def test_existing_plan_id_is_skipped(tmp_path, caplog):
    db = FakeDB(tables={'TB_PLAN_BUDGET': [('BUD_2024_000007'.ljust(30), 'P1'.ljust(30))]})
    loader = make_loader(tmp_path, db)
    with caplog.at_level(logging.WARNING):
        result = loader._load_child_table(BUDGET, [budget_row('P1'), budget_row('P1', '2023'), budget_row('P2')])
    assert result['skipped_existing'] == 2
    assert result['loaded'] == 1
    assert [r[1].strip() for r in db.inserted['TB_PLAN_BUDGET']] == ['P2']
    assert not any(m == 'executemany' and sql.startswith('DELETE') for m, sql, _ in db.log)
    assert any('--replace' in r.getMessage() for r in caplog.records)


def test_replace_deletes_then_inserts(tmp_path):
    db = FakeDB(tables={'TB_PLAN_BUDGET': [('BUD_2024_000007'.ljust(30), 'P1'.ljust(30)),
                                           ('BUD_2024_000008'.ljust(30), 'P9'.ljust(30))]})
    loader = make_loader(tmp_path, db, replace=True)
    result = loader._load_child_table(BUDGET, [budget_row('P1'), budget_row('P2')])
    deletes = [(sql, rows) for m, sql, rows in db.log if m == 'executemany' and sql.startswith('DELETE')]
    assert deletes == [('DELETE FROM TB_PLAN_BUDGET WHERE RTRIM(PLAN_ID) = :1', [('P1',)])]
    assert result['deleted'] == 1
    assert result['loaded'] == 2
    assert result['skipped_existing'] == 0
    # DELETE가 INSERT보다 먼저
    kinds = [sql.split()[0] for m, sql, _ in db.log if m == 'executemany']
    assert kinds == ['DELETE', 'INSERT']
    # P9의 기존 행은 그대로
    assert db.tables['TB_PLAN_BUDGET'] == [('BUD_2024_000008'.ljust(30), 'P9'.ljust(30))]


def test_new_ids_continue_after_existing_max(tmp_path):
    db = FakeDB(tables={'TB_PLAN_BUDGET': [
        ('BUD_2024_000007'.ljust(30), 'OLD1'.ljust(30)),
        ('BUD_2023_000012'.ljust(30), 'OLD2'.ljust(30)),
        ('LEGACY_ID'.ljust(30), 'OLD3'.ljust(30)),
    ]})
    loader = make_loader(tmp_path, db)
    loader._load_child_table(BUDGET, [budget_row('P1'), budget_row('P2', '2025')])
    ids = [r[0] for r in db.inserted['TB_PLAN_BUDGET']]
    assert ids == ['BUD_2024_000013'.ljust(30), 'BUD_2025_000014'.ljust(30)]
    assert all(len(i) == 30 for i in ids)


def test_batch_errors_are_counted(tmp_path, caplog):
    db = FakeDB(batch_error_offsets=[0, 2])
    loader = make_loader(tmp_path, db)
    with caplog.at_level(logging.WARNING):
        result = loader._load_child_table(BUDGET, [budget_row(f'P{i}') for i in range(4)])
    assert result['failed'] == 2
    assert result['loaded'] == 2
    executemany_calls = [m for m, sql, _ in db.log if m == 'executemany']
    assert executemany_calls == ['executemany']  # 행마다가 아니라 한 번에
    assert any('INSERT 실패 2건' in r.getMessage() for r in caplog.records)


def test_insert_exception_rolls_back(tmp_path):
    db = FakeDB(fail_insert=True)
    loader = make_loader(tmp_path, db)
    with pytest.raises(RuntimeError):
        loader._load_child_table(BUDGET, [budget_row('P1')])
    assert db.rollbacks == 1
    assert db.commits == 0


def test_achievement_order_from_csv_or_sequence(tmp_path):
    db = FakeDB()
    loader = make_loader(tmp_path, db)
    rows = [
        {'PLAN_ID': 'P1', 'ACHIEVEMENT_YEAR': '2023', 'ACHIEVEMENT_ORDER': '5', 'DESCRIPTION': 'a'},
        {'PLAN_ID': 'P1', 'ACHIEVEMENT_YEAR': '2023', 'DESCRIPTION': 'b'},
        {'PLAN_ID': 'P2', 'ACHIEVEMENT_YEAR': '2023', 'ACHIEVEMENT_ORDER': '', 'DESCRIPTION': 'c'},
    ]
    loader._load_child_table(ACH, rows)
    assert [(r[1].strip(), r[3], r[4]) for r in db.inserted['TB_PLAN_ACHIEVEMENTS']] == [
        ('P1', 5, 'a'), ('P1', 2, 'b'), ('P2', 1, 'c')]


def _write_csv(path, header, rows=()):
    with open(path, 'w', newline='', encoding='utf-8-sig') as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def test_empty_csvs(tmp_path):
    _write_csv(tmp_path / "TB_PLAN_DATA.csv", ['PLAN_ID', 'YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM'])
    for spec in CHILD_TABLES:
        _write_csv(tmp_path / spec.csv_file, ['PLAN_ID', spec.year_col])
    # 이전 실행의 리포트가 남아 있어도 새로 써야 함
    (tmp_path / "matching_reports").mkdir()
    (tmp_path / "matching_reports" / "unmatched_records.csv").write_text("old\nstale\n", encoding='utf-8')

    db = FakeDB()
    loader = make_loader(tmp_path, db)
    loader.load_with_matching()

    stats = loader.load_stats
    assert stats['total_records'] == 0
    assert stats['records_by_table'] == {spec.table: 0 for spec in CHILD_TABLES}
    assert not any(m == 'executemany' for m, _, _ in db.log)
    for name in ("matching_report.csv", "unmatched_records.csv"):
        with open(tmp_path / "matching_reports" / name, encoding='utf-8-sig') as f:
            lines = f.read().splitlines()
        assert len(lines) == 1 and lines[0].startswith('csv_index')


def test_full_load_with_matching(tmp_path):
    _write_csv(tmp_path / "TB_PLAN_DATA.csv", ['PLAN_ID', 'YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM'],
               [['P1', '2024', 'a', 'b'], ['TEMP_2024_0002', '2024', 'c', 'd']])
    _write_csv(tmp_path / "TB_PLAN_BUDGET.csv", list(budget_row('x').keys()),
               [list(budget_row('P1').values()), list(budget_row('TEMP_2024_0002').values())])
    write_db = FakeDB()
    loader = make_loader(tmp_path, write_db)
    loader.load_with_matching()
    stats = loader.load_stats
    assert stats['matched'] == 1 and stats['unmatched'] == 1
    assert stats['records_by_table']['TB_PLAN_BUDGET'] == 1
    assert stats['skipped_unmatched'] == 1
    assert stats['total_records'] == 1


def test_copy_plan_data_only_missing_ids(tmp_path):
    write_db = FakeDB(tables={'TB_PLAN_DATA': [('P1'.ljust(30), None)]})
    read_db = FakeDB(plan_data_columns=('PLAN_ID', 'YEAR'),
                     plan_data_rows=[('P1'.ljust(30), 2024), ('P2'.ljust(30), 2024)])
    loader = make_loader(tmp_path, write_db, read_db)
    loader._copy_plan_data_to_dev()
    inserts = [(sql, rows) for m, sql, rows in write_db.log if m == 'executemany']
    assert len(inserts) == 1
    sql, rows = inserts[0]
    assert sql == 'INSERT INTO TB_PLAN_DATA (PLAN_ID, YEAR) VALUES (:1, :2)'
    assert rows == [('P2'.ljust(30), 2024)]
    assert write_db.commits == 1
    # 읽기 DB에는 SELECT만
    assert all(m == 'execute' and sql.startswith('SELECT') for m, sql, _ in read_db.log)


# ----------------------------------------------------------------------
# 추정 매칭 보류 (matching_review.csv)
# ----------------------------------------------------------------------
REVIEW_HEADER = ['YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM', 'PLAN_ID', 'NOTE', 'MATCH_STATUS', 'MATCH_SCORE',
                 'MATCH_REASON', 'DB_BIZ_NM', 'DB_DETAIL_BIZ_NM', 'LOAD']


def _review_row(plan_id, status, load):
    return ['2024', 'b', 'd', plan_id, '', status, '95', '', '', '', load]


def _write_load_inputs(tmp_path, with_review=True):
    """P1 확정(적재), P2 추정(보류), P3 확정이지만 추정과 섞임(보류), TEMP 미매칭"""
    _write_csv(tmp_path / "TB_PLAN_DATA.csv", ['PLAN_ID', 'YEAR', 'BIZ_NM', 'DETAIL_BIZ_NM'],
               [['P1', '2024', 'a', 'b'], ['P2', '2024', 'c', 'd'], ['P3', '2024', 'e', 'f'],
                ['P3', '2024', 'g', 'h'], ['TEMP_2024_0005', '2024', 'i', 'j']])
    _write_csv(tmp_path / "TB_PLAN_BUDGET.csv", list(budget_row('x').keys()),
               [list(budget_row(p).values()) for p in ('P1', 'P2', 'P2', 'P3', 'TEMP_2024_0005')])
    if with_review:
        _write_csv(tmp_path / "matching_review.csv", REVIEW_HEADER, [
            _review_row('P2', '추정', '보류(추정 매칭)'),
            _review_row('P3', '추정', '보류(추정 매칭)'),
            _review_row('P3', '확정', '보류(같은 PLAN_ID에 추정 매칭 섞임)'),
            _review_row('TEMP_2024_0005', '미매칭', '제외(미매칭)'),
            _review_row('P1', '확정', '적재'),
        ])


def test_tentative_plan_ids_are_held_by_default(tmp_path):
    _write_load_inputs(tmp_path)
    write_db = FakeDB()
    loader = make_loader(tmp_path, write_db)
    loader.load_with_matching()
    stats = loader.load_stats
    assert loader.held_plan_ids == {'P2', 'P3'}
    assert [r[1].strip() for r in write_db.inserted['TB_PLAN_BUDGET']] == ['P1']
    assert stats['skipped_tentative'] == 3
    assert stats['details_by_table']['TB_PLAN_BUDGET']['skipped_tentative'] == 3
    assert stats['skipped_unmatched'] == 1
    assert stats['total_records'] == 1


def test_include_tentative_loads_everything_matched(tmp_path):
    _write_load_inputs(tmp_path)
    write_db = FakeDB()
    loader = make_loader(tmp_path, write_db, include_tentative=True)
    loader.load_with_matching()
    assert loader.held_plan_ids == set()
    assert [r[1].strip() for r in write_db.inserted['TB_PLAN_BUDGET']] == ['P1', 'P2', 'P2', 'P3']
    assert loader.load_stats['skipped_tentative'] == 0


def test_missing_review_file_loads_all_with_warning(tmp_path, caplog):
    _write_load_inputs(tmp_path, with_review=False)
    write_db = FakeDB()
    loader = make_loader(tmp_path, write_db)
    with caplog.at_level(logging.WARNING):
        loader.load_with_matching()
    assert [r[1].strip() for r in write_db.inserted['TB_PLAN_BUDGET']] == ['P1', 'P2', 'P2', 'P3']
    assert sum('matching_review.csv 없음' in r.getMessage() for r in caplog.records) == 1


def test_copy_plan_data_excludes_held_plan_ids(tmp_path):
    _write_load_inputs(tmp_path)
    write_db = FakeDB()
    read_db = FakeDB(plan_data_columns=('PLAN_ID', 'YEAR'),
                     plan_data_rows=[(p.ljust(30), 2024) for p in ('P1', 'P2', 'P3', 'P4')])
    loader = make_loader(tmp_path, write_db, read_db)
    loader.load_with_matching()
    copies = [rows for m, sql, rows in write_db.log
              if m == 'executemany' and sql.startswith('INSERT INTO TB_PLAN_DATA')]
    assert copies == [[('P1'.ljust(30), 2024), ('P4'.ljust(30), 2024)]]

    # include_tentative면 복사도 예전처럼
    write_db = FakeDB()
    loader = make_loader(tmp_path, write_db, read_db, include_tentative=True)
    loader.load_with_matching()
    copies = [rows for m, sql, rows in write_db.log
              if m == 'executemany' and sql.startswith('INSERT INTO TB_PLAN_DATA')]
    assert [r[0].strip() for r in copies[0]] == ['P1', 'P2', 'P3', 'P4']


def test_review_file_saved_as_cp949_keeps_hold(tmp_path):
    # 엑셀로 열어 저장(cp949)한 검토 파일도 읽혀서 보류가 유지돼야 함
    _write_load_inputs(tmp_path)
    path = tmp_path / "matching_review.csv"
    path.write_bytes(path.read_bytes().decode('utf-8-sig').encode('cp949'))
    write_db = FakeDB()
    loader = make_loader(tmp_path, write_db)
    loader.load_with_matching()
    assert loader.held_plan_ids == {'P2', 'P3'}
    assert [r[1].strip() for r in write_db.inserted['TB_PLAN_BUDGET']] == ['P1']


def test_broken_review_file_stops_before_any_write(tmp_path):
    from load_oracle_direct import ReviewFileError
    _write_load_inputs(tmp_path)
    _write_csv(tmp_path / "matching_review.csv", ['연도', '사업'], [['2024', 'x']])   # PLAN_ID/LOAD 컬럼 없음
    write_db = FakeDB()
    read_db = FakeDB(plan_data_rows=[('P1'.ljust(30), 2024)])
    loader = make_loader(tmp_path, write_db, read_db)
    with pytest.raises(ReviewFileError, match='--include-tentative'):
        loader.load_with_matching()
    # INSERT·복사·SELECT 어느 것도 일어나지 않음
    assert write_db.log == [] and read_db.log == [] and write_db.inserted == {}

    # 디코딩할 수 없는 파일도 마찬가지
    (tmp_path / "matching_review.csv").write_bytes(b'\xff\xfe\x00\x81\xff')
    with pytest.raises(ReviewFileError):
        make_loader(tmp_path, write_db, read_db).load_with_matching()
    assert write_db.log == []

    # include_tentative면 파일을 읽지 않으므로 적재 진행
    loader = make_loader(tmp_path, write_db, read_db, include_tentative=True)
    loader.load_with_matching()
    assert len(write_db.inserted['TB_PLAN_BUDGET']) == 4
