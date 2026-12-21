#!/usr/bin/env python3
"""
Oracle 데이터베이스 직접 적재 모듈
- BICS (읽기): 기존 TB_PLAN_DATA를 BICS_DEV로 복사할 때만 사용 (SELECT만 수행)
- BICS_DEV (쓰기): 하위 테이블 적재

PLAN_ID 매칭은 정규화 단계(normalize_government_standard.py)에서 끝나 있으므로,
이 모듈은 CSV의 PLAN_ID를 그대로 사용해 하위 테이블 4개를 적재합니다.
- PLAN_ID가 없거나 TEMP_로 시작하는 행(매칭 실패 = 신규 사업 추정)은 적재하지 않음
- matching_review.csv에서 '보류'인 PLAN_ID(추정 매칭이 섞인 사업)는 기본적으로 적재하지 않음
  (include_tentative=True / --include-tentative면 예전처럼 적재. 검토 파일이 없으면 경고 후 전부 적재,
   있는데 읽을 수 없으면 ReviewFileError로 아무것도 적재하지 않고 중단)
- 이미 적재된 PLAN_ID의 행은 기본적으로 건너뜀 (replace=True면 지우고 다시 적재)
- executemany + batcherrors로 한 번에 적재하고, 실패 건수를 집계해 경고로 출력
"""
import csv
import re
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from normalization.review import REVIEW_FILE, ReviewFileError, read_held_plan_ids  # noqa: F401 (ReviewFileError 재노출)
from oracle_db_manager import OracleDBManager

logger = logging.getLogger(__name__)

# 하위 테이블 ID / PLAN_ID 컬럼 길이 (CHAR(30))
ID_LENGTH = 30


def safe_float(val: Any) -> Optional[float]:
    """'1,234' 같은 문자열을 float로 (비어 있거나 숫자가 아니면 None)"""
    try:
        if val and str(val).strip():
            return float(str(val).replace(',', ''))
    except (ValueError, TypeError):
        pass
    return None


def _pad_id(value: str) -> str:
    """CHAR(30) 컬럼 형식으로 패딩"""
    return value.ljust(ID_LENGTH)[:ID_LENGTH]


# ---------------------------------------------------------------------------
# 하위 테이블 정의
#   to_bind(record, row_id, padded_plan_id, year, order_in_plan) -> INSERT 바인드 튜플
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ChildTableSpec:
    table: str
    csv_file: str
    id_col: str
    prefix: str
    year_col: str
    insert_sql: str
    to_bind: Callable[[Dict[str, str], str, str, int, int], Tuple]


def _budget_bind(record, row_id, plan_id, year, order):
    return (
        row_id,
        plan_id,
        year,
        record.get('CATEGORY', '계획'),
        safe_float(record.get('TOTAL_AMOUNT')),
        safe_float(record.get('GOV_AMOUNT')),
        safe_float(record.get('PRIVATE_AMOUNT')),
        safe_float(record.get('LOCAL_AMOUNT')),
        safe_float(record.get('ETC_AMOUNT')),
    )


def _schedule_bind(record, row_id, plan_id, year, order):
    return (
        row_id,
        plan_id,
        year,
        record.get('QUARTER', ''),
        (record.get('TASK_NAME') or '')[:768],
        (record.get('TASK_CONTENT') or '')[:4000],
        record.get('START_DATE'),
        record.get('END_DATE'),
    )


def _performance_bind(record, row_id, plan_id, year, order):
    return (
        row_id,
        plan_id,
        year,
        (record.get('PERFORMANCE_TYPE') or '')[:100],
        (record.get('CATEGORY') or '')[:200],
        safe_float(record.get('VALUE')),
        (record.get('UNIT') or '')[:50],
        (record.get('ORIGINAL_TEXT') or '')[:4000],
    )


def _achievement_bind(record, row_id, plan_id, year, order):
    # CSV에 순서 값이 있으면 사용, 없으면 PLAN_ID 안에서의 순번
    raw_order = (record.get('ACHIEVEMENT_ORDER') or '').strip()
    try:
        achievement_order = int(float(raw_order)) if raw_order else order
    except ValueError:
        achievement_order = order
    return (
        row_id,
        plan_id,
        year,
        achievement_order,
        (record.get('DESCRIPTION') or '')[:4000],
    )


CHILD_TABLES: List[ChildTableSpec] = [
    ChildTableSpec(
        table='TB_PLAN_BUDGET', csv_file='TB_PLAN_BUDGET.csv', id_col='BUDGET_ID', prefix='BUD',
        year_col='BUDGET_YEAR',
        insert_sql="""
            INSERT INTO TB_PLAN_BUDGET (
                BUDGET_ID, PLAN_ID, BUDGET_YEAR, CATEGORY,
                TOTAL_AMOUNT, GOV_AMOUNT, PRIVATE_AMOUNT, LOCAL_AMOUNT, ETC_AMOUNT
            ) VALUES (
                :1, :2, :3, :4, :5, :6, :7, :8, :9
            )
        """,
        to_bind=_budget_bind,
    ),
    ChildTableSpec(
        table='TB_PLAN_SCHEDULE', csv_file='TB_PLAN_SCHEDULE.csv', id_col='SCHEDULE_ID', prefix='SCH',
        year_col='SCHEDULE_YEAR',
        insert_sql="""
            INSERT INTO TB_PLAN_SCHEDULE (
                SCHEDULE_ID, PLAN_ID, SCHEDULE_YEAR, QUARTER,
                TASK_NAME, TASK_CONTENT, START_DATE, END_DATE
            ) VALUES (
                :1, :2, :3, :4, :5, :6, TO_DATE(:7, 'YYYY-MM-DD'), TO_DATE(:8, 'YYYY-MM-DD')
            )
        """,
        to_bind=_schedule_bind,
    ),
    ChildTableSpec(
        table='TB_PLAN_PERFORMANCE', csv_file='TB_PLAN_PERFORMANCE.csv', id_col='PERFORMANCE_ID', prefix='PRF',
        year_col='PERFORMANCE_YEAR',
        insert_sql="""
            INSERT INTO TB_PLAN_PERFORMANCE (
                PERFORMANCE_ID, PLAN_ID, PERFORMANCE_YEAR, PERFORMANCE_TYPE,
                CATEGORY, VALUE, UNIT, ORIGINAL_TEXT
            ) VALUES (
                :1, :2, :3, :4, :5, :6, :7, :8
            )
        """,
        to_bind=_performance_bind,
    ),
    ChildTableSpec(
        table='TB_PLAN_ACHIEVEMENTS', csv_file='TB_PLAN_ACHIEVEMENTS.csv', id_col='ACHIEVEMENT_ID', prefix='ACH',
        year_col='ACHIEVEMENT_YEAR',
        insert_sql="""
            INSERT INTO TB_PLAN_ACHIEVEMENTS (
                ACHIEVEMENT_ID, PLAN_ID, ACHIEVEMENT_YEAR,
                ACHIEVEMENT_ORDER, DESCRIPTION
            ) VALUES (
                :1, :2, :3, :4, :5
            )
        """,
        to_bind=_achievement_bind,
    ),
]


class OracleDirectLoader:
    """Oracle DB 직접 적재 클래스"""

    def __init__(self, db_config_read: Dict, db_config_write: Dict, csv_dir: str, replace: bool = False,
                 include_tentative: bool = False):
        """
        Args:
            db_config_read: 읽기용 DB 설정 (BICS - TB_PLAN_DATA 복사 원본, SELECT만)
            db_config_write: 쓰기용 DB 설정 (BICS_DEV - 하위 테이블 적재)
            csv_dir: CSV 파일 디렉토리
            replace: True면 이미 적재된 PLAN_ID의 하위 데이터를 지우고 다시 적재
            include_tentative: True면 추정 매칭(matching_review.csv의 '보류') PLAN_ID도 적재
        """
        self.db_config_read = db_config_read
        self.db_config_write = db_config_write
        self.csv_dir = Path(csv_dir)
        self.replace = replace
        self.include_tentative = include_tentative
        # 적재 보류 PLAN_ID (load_with_matching에서 matching_review.csv를 읽어 채움)
        self.held_plan_ids: Set[str] = set()

        self.db_manager_read = None  # BICS (읽기)
        self.db_manager_write = None  # BICS_DEV (쓰기)

        # 적재 통계
        self.load_stats = {
            'total_records': 0,
            'matched': 0,
            'unmatched': 0,
            'diff_found': 0,
            'records_by_table': {},     # {테이블: 적재 건수}
            'skipped_unmatched': 0,     # PLAN_ID 없음/TEMP_ (매칭 실패 사업)
            'skipped_invalid': 0,       # 연도 없음/형식 오류
            'skipped_existing': 0,      # 이미 적재된 PLAN_ID (replace=False)
            'skipped_tentative': 0,     # 추정 매칭으로 보류된 PLAN_ID (include_tentative=False)
            'deleted': 0,               # replace=True로 지운 기존 행
            'failed': 0,                # INSERT 실패 (batcherrors)
            'details_by_table': {},     # {테이블: {위 항목별 건수}}
        }

    def connect(self):
        """데이터베이스 연결"""
        try:
            # 읽기용 DB 연결 (BICS)
            logger.info(f"🔗 읽기용 DB 연결 중... ({self.db_config_read['user']}@{self.db_config_read['host']})")
            self.db_manager_read = OracleDBManager(self.db_config_read)
            self.db_manager_read.connect()
            logger.info("✅ 읽기용 DB 연결 성공")

            # 쓰기용 DB 연결 (BICS_DEV)
            logger.info(f"🔗 쓰기용 DB 연결 중... ({self.db_config_write['user']}@{self.db_config_write['host']})")
            self.db_manager_write = OracleDBManager(self.db_config_write)
            self.db_manager_write.connect()
            logger.info("✅ 쓰기용 DB 연결 성공")

        except Exception as e:
            logger.error(f"❌ DB 연결 실패: {e}")
            raise

    def close(self):
        """연결 종료"""
        if self.db_manager_read:
            self.db_manager_read.close()
        if self.db_manager_write:
            self.db_manager_write.close()

    def __enter__(self) -> "OracleDirectLoader":
        self.connect()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _copy_plan_data_to_dev(self):
        """
        BICS의 TB_PLAN_DATA 중 BICS_DEV에 없는 PLAN_ID만 복사 (하위 테이블 FK 제약조건용)
        - 실패해도 로그만 남기고 계속 진행
        """
        logger.info("📋 TB_PLAN_DATA 복사 확인 중...")
        write_conn = self.db_manager_write.connection

        try:
            # BICS_DEV에 이미 있는 PLAN_ID
            with write_conn.cursor() as cursor_write:
                cursor_write.execute("SELECT PLAN_ID FROM TB_PLAN_DATA")
                dev_plan_ids = {(row[0] or '').strip() for row in cursor_write.fetchall()}

            # BICS에서 데이터 조회 (SELECT만)
            with self.db_manager_read.connection.cursor() as cursor_read:
                cursor_read.execute("SELECT * FROM TB_PLAN_DATA WHERE DELETE_YN = 'N'")
                columns = [desc[0] for desc in cursor_read.description]
                rows = cursor_read.fetchall()

            plan_id_idx = columns.index('PLAN_ID')
            new_rows = [row for row in rows if (row[plan_id_idx] or '').strip() not in dev_plan_ids]
            if self.held_plan_ids:
                # 적재 보류(추정 매칭) 사업은 FK용 복사도 하지 않음
                before = len(new_rows)
                new_rows = [row for row in new_rows if (row[plan_id_idx] or '').strip() not in self.held_plan_ids]
                if before != len(new_rows):
                    logger.info(f"   적재 보류 PLAN_ID {before - len(new_rows)}건은 복사하지 않음")

            if not new_rows:
                logger.info(f"✅ BICS_DEV.TB_PLAN_DATA 최신 상태 (기존 {len(dev_plan_ids)}건, 추가 복사 없음)")
                return

            placeholders = ', '.join([f':{i+1}' for i in range(len(columns))])
            insert_sql = f"INSERT INTO TB_PLAN_DATA ({', '.join(columns)}) VALUES ({placeholders})"
            with write_conn.cursor() as cursor_write:
                cursor_write.executemany(insert_sql, new_rows)
            write_conn.commit()
            logger.info(f"✅ TB_PLAN_DATA 복사 완료: {len(new_rows)}건 추가 (기존 {len(dev_plan_ids)}건)")

        except Exception as e:
            logger.error(f"❌ TB_PLAN_DATA 복사 실패: {e}")
            try:
                write_conn.rollback()
            except Exception:
                pass
            # 실패해도 계속 진행 (이미 존재할 수 있음)

    def _load_held_plan_ids(self) -> None:
        """
        matching_review.csv에서 적재 보류 PLAN_ID 읽기 (include_tentative면 읽지 않고 비움)
        파일이 있는데 읽을 수 없으면 ReviewFileError가 그대로 올라가 적재가 시작되지 않음
        """
        self.held_plan_ids = set()
        if self.include_tentative:
            logger.info("ℹ️ --include-tentative: 추정 매칭 사업도 적재합니다")
            return
        try:
            held = read_held_plan_ids(self.csv_dir)
        except ReviewFileError as e:
            logger.error(f"❌ {e}")
            raise
        if held is None:
            logger.warning(f"⚠️ {REVIEW_FILE} 없음(이전 버전 CSV) - 추정 매칭 구분 없이 전부 적재합니다")
            return
        self.held_plan_ids = held
        if held:
            logger.info(f"⏸️ 추정 매칭으로 적재 보류: PLAN_ID {len(held)}개 ({REVIEW_FILE}의 LOAD='보류' 행 확인, "
                        f"맞으면 대응표에 추가하거나 --include-tentative)")

    def _read_csv(self, filename: str) -> List[Dict]:
        """CSV 파일 읽기"""
        csv_path = self.csv_dir / filename
        if not csv_path.exists():
            logger.warning(f"⚠️ CSV 파일 없음: {filename}")
            return []

        try:
            with open(csv_path, 'r', encoding='utf-8-sig') as f:
                reader = csv.DictReader(f)
                return list(reader)
        except Exception as e:
            logger.error(f"❌ CSV 읽기 실패 {filename}: {e}")
            return []

    def _generate_id(self, prefix: str, year: int, seq: int) -> str:
        """ID 생성 (CHAR(30) 포맷, 예: BUD_2024_000001)"""
        return _pad_id(f"{prefix}_{year}_{seq:06d}")

    def _load_child_table(self, spec: ChildTableSpec, records: List[Dict]) -> Dict[str, int]:
        """
        하위 테이블 1개 적재

        ① PLAN_ID 없음 / TEMP_ / 연도 없음 행 제외
        ② 대상 테이블의 기존 ID, PLAN_ID 조회
        ③ 이미 적재된 PLAN_ID 행은 건너뜀 (replace=True면 기존 행 DELETE 후 다시 적재)
        ④ 새 ID 순번은 기존 최대 순번 다음부터
        ⑤ executemany(batcherrors=True)로 적재, 실패 건수 집계
        ⑥ commit (예외 시 rollback 후 다시 raise)
        """
        result = {'csv_rows': len(records), 'loaded': 0, 'skipped_unmatched': 0, 'skipped_tentative': 0,
                  'skipped_invalid': 0, 'skipped_existing': 0, 'deleted': 0, 'failed': 0}
        if not records:
            return result

        # ① 적재 대상 행 선별
        valid: List[Tuple[Dict, str, int, int]] = []  # (record, plan_id, year, PLAN_ID 내 순번)
        order_in_plan: Dict[str, int] = {}
        no_plan_id = temp_plan_id = 0
        for record in records:
            plan_id = (record.get('PLAN_ID') or '').strip()
            if not plan_id:
                no_plan_id += 1
                continue
            if plan_id.startswith('TEMP_'):
                temp_plan_id += 1
                continue
            if plan_id in self.held_plan_ids:
                result['skipped_tentative'] += 1
                continue
            try:
                year = int((record.get(spec.year_col) or '').strip())
            except ValueError:
                result['skipped_invalid'] += 1
                continue
            order_in_plan[plan_id] = order_in_plan.get(plan_id, 0) + 1
            valid.append((record, plan_id, year, order_in_plan[plan_id]))

        result['skipped_unmatched'] = no_plan_id + temp_plan_id
        if no_plan_id or temp_plan_id:
            logger.info(f"   {spec.table}: 매칭 안 된 행 제외 (PLAN_ID 없음 {no_plan_id}건, TEMP_ {temp_plan_id}건)")
        if result['skipped_tentative']:
            logger.info(f"   {spec.table}: 추정 매칭 보류 행 제외 {result['skipped_tentative']}건")
        if result['skipped_invalid']:
            logger.warning(f"   ⚠️ {spec.table}: 연도({spec.year_col}) 없음/형식 오류로 제외 {result['skipped_invalid']}건")
        if not valid:
            return result

        conn = self.db_manager_write.connection
        try:
            with conn.cursor() as cursor:
                # ② 기존 ID / PLAN_ID 조회
                cursor.execute(f"SELECT {spec.id_col}, PLAN_ID FROM {spec.table}")
                existing_ids = set()
                existing_plan_ids = set()
                for row_id, plan_id in cursor.fetchall():
                    existing_ids.add((row_id or '').strip())
                    existing_plan_ids.add((plan_id or '').strip())

                # ③ 이미 적재된 사업 처리
                already = {plan_id for _, plan_id, _, _ in valid if plan_id in existing_plan_ids}
                if already:
                    if self.replace:
                        cursor.executemany(
                            f"DELETE FROM {spec.table} WHERE RTRIM(PLAN_ID) = :1",
                            [(plan_id,) for plan_id in sorted(already)]
                        )
                        result['deleted'] = cursor.rowcount or 0
                        logger.info(f"   {spec.table}: 기존 데이터 교체 - PLAN_ID {len(already)}개의 기존 행 삭제")
                    else:
                        before = len(valid)
                        valid = [v for v in valid if v[1] not in already]
                        result['skipped_existing'] = before - len(valid)
                        logger.warning(
                            f"   ⚠️ {spec.table}: 이미 적재된 PLAN_ID {len(already)}개의 행 "
                            f"{result['skipped_existing']}건 건너뜀 (다시 적재하려면 --replace 사용)"
                        )

                # ④ ID 생성 (기존 최대 순번 다음부터)
                id_pattern = re.compile(rf'^{spec.prefix}_\d{{4}}_(\d+)$')
                max_seq = 0
                for existing_id in existing_ids:
                    m = id_pattern.match(existing_id)
                    if m:
                        max_seq = max(max_seq, int(m.group(1)))

                bind_rows = []
                seq = max_seq
                for record, plan_id, year, order in valid:
                    seq += 1
                    row_id = self._generate_id(spec.prefix, year, seq)
                    while row_id.strip() in existing_ids:  # 형식이 달라 순번 계산에서 빠진 ID와의 충돌 방지
                        seq += 1
                        row_id = self._generate_id(spec.prefix, year, seq)
                    bind_rows.append(spec.to_bind(record, row_id, _pad_id(plan_id), year, order))

                # ⑤ 일괄 INSERT
                if bind_rows:
                    cursor.executemany(spec.insert_sql, bind_rows, batcherrors=True)
                    errors = cursor.getbatcherrors() or []
                    result['failed'] = len(errors)
                    result['loaded'] = len(bind_rows) - len(errors)
                    if errors:
                        logger.warning(f"   ⚠️ {spec.table}: INSERT 실패 {len(errors)}건 (앞의 5건)")
                        for error in errors[:5]:
                            logger.warning(f"      - 행 {getattr(error, 'offset', '?')}: {getattr(error, 'message', error)}")

            # ⑥ 커밋
            conn.commit()
        except Exception:
            conn.rollback()
            raise

        return result

    def _generate_matching_report(self, plan_data: List[Dict]):
        """매칭 리포트 생성 (0건이어도 헤더와 함께 항상 새로 씀)"""
        report_dir = self.csv_dir / "matching_reports"
        report_dir.mkdir(exist_ok=True)

        matched_records = []
        unmatched_records = []

        for idx, record in enumerate(plan_data):
            plan_id = record.get('PLAN_ID', '')
            year = record.get('YEAR')
            biz_nm = record.get('BIZ_NM', '')
            detail_biz_nm = record.get('DETAIL_BIZ_NM', '')

            if plan_id and not plan_id.startswith('TEMP_'):
                matched_records.append({
                    'csv_index': idx + 1,
                    'year': year,
                    'biz_nm': biz_nm,
                    'detail_biz_nm': detail_biz_nm,
                    'plan_id': plan_id,
                    'status': 'matched'
                })
                self.load_stats['matched'] += 1
            else:
                unmatched_records.append({
                    'csv_index': idx + 1,
                    'year': year,
                    'biz_nm': biz_nm,
                    'detail_biz_nm': detail_biz_nm,
                    'plan_id': plan_id,
                    'reason': '매칭실패-신규사업'
                })
                self.load_stats['unmatched'] += 1

        # 매칭 리포트 저장
        with open(report_dir / "matching_report.csv", 'w', newline='', encoding='utf-8-sig') as f:
            writer = csv.DictWriter(f, fieldnames=['csv_index', 'year', 'biz_nm', 'detail_biz_nm', 'plan_id', 'status'])
            writer.writeheader()
            writer.writerows(matched_records)

        # 매칭 실패 리포트 저장
        with open(report_dir / "unmatched_records.csv", 'w', newline='', encoding='utf-8-sig') as f:
            writer = csv.DictWriter(f, fieldnames=['csv_index', 'year', 'biz_nm', 'detail_biz_nm', 'plan_id', 'reason'])
            writer.writeheader()
            writer.writerows(unmatched_records)

        logger.info(f"📊 매칭 리포트 생성: {report_dir}")
        logger.info(f"   - PLAN_ID 있음: {len(matched_records)}건")
        logger.info(f"   - 매칭 실패(TEMP_): {len(unmatched_records)}건")
        logger.info(f"   (확정/추정 구분과 사업별 적재 여부는 {self.csv_dir / REVIEW_FILE} 참고)")

    def load_with_matching(self):
        """매칭 기반 데이터 적재 (메인 메서드)"""
        logger.info("\n" + "=" * 80)
        logger.info("🚀 매칭 기반 데이터 적재 시작")
        logger.info("=" * 80)

        # 0. 적재 보류 PLAN_ID (matching_review.csv)
        self._load_held_plan_ids()

        # 1. TB_PLAN_DATA 복사 (BICS → BICS_DEV, 없는 PLAN_ID만, 보류 PLAN_ID 제외)
        self._copy_plan_data_to_dev()

        # 2. CSV 파일 읽기
        plan_data = self._read_csv("TB_PLAN_DATA.csv")
        child_records = {spec.table: self._read_csv(spec.csv_file) for spec in CHILD_TABLES}

        logger.info(f"\n📂 CSV 파일 로드:")
        logger.info(f"   - TB_PLAN_DATA: {len(plan_data)}건")
        for table, records in child_records.items():
            logger.info(f"   - {table}: {len(records)}건")

        # 3. 매칭 리포트 생성
        self._generate_matching_report(plan_data)

        # 4. 하위 테이블 적재
        logger.info(f"\n📥 하위 테이블 적재 중... (replace={'예' if self.replace else '아니오'})")
        stats = self.load_stats
        for spec in CHILD_TABLES:
            result = self._load_child_table(spec, child_records[spec.table])
            stats['records_by_table'][spec.table] = result['loaded']
            stats['details_by_table'][spec.table] = result
            for key in ('skipped_unmatched', 'skipped_tentative', 'skipped_invalid', 'skipped_existing',
                        'deleted', 'failed'):
                stats[key] += result[key]
            logger.info(
                f"   ✅ {spec.table}: 적재 {result['loaded']}건 / 건너뜀(미매칭 {result['skipped_unmatched']}, "
                f"추정보류 {result['skipped_tentative']}, 기존 {result['skipped_existing']}, "
                f"연도오류 {result['skipped_invalid']}) / 실패 {result['failed']}건"
            )

        # 5. 총 적재 레코드 계산
        stats['total_records'] = sum(stats['records_by_table'].values())

        logger.info("\n" + "=" * 80)
        skipped = (stats['skipped_unmatched'] + stats['skipped_tentative'] + stats['skipped_existing']
                   + stats['skipped_invalid'])
        logger.info(f"✅ 적재 완료: 총 {stats['total_records']}건 "
                    f"(건너뜀 {skipped}건 - 그중 추정 매칭 보류 {stats['skipped_tentative']}건, "
                    f"실패 {stats['failed']}건)")
        logger.info("=" * 80)


if __name__ == "__main__":
    import argparse
    from config import ORACLE_CONFIG_READ, ORACLE_CONFIG_WRITE, NORMALIZED_OUTPUT_GOVERNMENT_DIR, missing_db_settings

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s'
    )

    parser = argparse.ArgumentParser(description='정규화된 CSV를 BICS_DEV 하위 테이블에 적재')
    parser.add_argument('--replace', action='store_true',
                        help='이미 적재된 사업(PLAN_ID)의 하위 데이터를 지우고 다시 적재')
    parser.add_argument('--include-tentative', action='store_true',
                        help='추정 매칭(matching_review.csv의 보류) 사업도 적재 (예전 동작)')
    args = parser.parse_args()

    missing = missing_db_settings()
    if missing:
        print(f"❌ DB 비밀번호 환경변수가 설정되지 않았습니다: {', '.join(missing)}")
        print("   .env.example을 복사해 .env를 만들고 값을 채우세요.")
        raise SystemExit(1)

    loader = OracleDirectLoader(
        db_config_read=ORACLE_CONFIG_READ,
        db_config_write=ORACLE_CONFIG_WRITE,
        csv_dir=str(NORMALIZED_OUTPUT_GOVERNMENT_DIR),
        replace=args.replace,
        include_tentative=args.include_tentative,
    )

    try:
        loader.connect()
        loader.load_with_matching()
    finally:
        loader.close()
