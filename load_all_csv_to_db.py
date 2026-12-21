"""
CSV를 DB에 밀어넣는 스크립트 - 테이블 DROP 후 재생성

⚠️ 경고: 구버전 보조 스크립트입니다.
- TB_PLAN_BUDGET / TB_PLAN_SCHEDULE / TB_PLAN_PERFORMANCE 테이블을 DROP한 뒤,
  CSV 컬럼 그대로 PK/FK 없는 형태로 다시 만들고 데이터를 넣습니다.
- main.py 파이프라인(load_oracle_direct.py)이 사용하는 테이블 스키마
  (BUDGET_ID 등 ID 컬럼, PK/FK 제약조건)와 호환되지 않습니다.
- 기존 데이터와 테이블 구조가 모두 사라지므로, 일반적인 적재에는 main.py를 사용하세요.
- 항상 쓰기용 계정(ORACLE_CONFIG_WRITE, BICS_DEV)에만 접속합니다.

사용법:
    python load_all_csv_to_db.py          # 대상 계정 확인 후 'yes' 입력 시 실행
    python load_all_csv_to_db.py --yes    # 확인 생략
"""

import argparse
import pandas as pd
import sys
from pathlib import Path
from oracle_db_manager import OracleDBManager
from config import ORACLE_CONFIG_WRITE, missing_db_settings


def _budget_col_type(col: str) -> str:
    """TB_PLAN_BUDGET 컬럼 타입 (금액/연도는 NUMBER, 나머지 VARCHAR2(500))"""
    if 'AMOUNT' in col or 'PRC' in col:
        return "NUMBER"
    if 'YEAR' in col:
        return "NUMBER"
    return "VARCHAR2(500)"


def _text_col_type(col: str) -> str:
    """TB_PLAN_SCHEDULE / TB_PLAN_PERFORMANCE 컬럼 타입 (PLAN_ID만 VARCHAR2(50), 나머지 CLOB)"""
    if col == 'PLAN_ID':
        return "VARCHAR2(50)"
    return "CLOB"


def _to_bind_value(value):
    """DataFrame 값 → DB 바인드 값 (NaN은 None, numpy 스칼라는 파이썬 기본형)"""
    if pd.isna(value):
        return None
    return value.item() if hasattr(value, 'item') else value


# (테이블명, CSV 파일명, 컬럼 타입 결정 함수) - 적재 순서
TABLES = [
    ('TB_PLAN_BUDGET', 'TB_PLAN_BUDGET.csv', _budget_col_type),
    ('TB_PLAN_SCHEDULE', 'TB_PLAN_SCHEDULE.csv', _text_col_type),
    ('TB_PLAN_PERFORMANCE', 'TB_PLAN_PERFORMANCE.csv', _text_col_type),
]

# DROP 순서
DROP_ORDER = ['TB_PLAN_PERFORMANCE', 'TB_PLAN_SCHEDULE', 'TB_PLAN_BUDGET']


def load_all_csv_to_db(assume_yes: bool = False):
    """CSV를 DB에 밀어넣기"""

    csv_dir = Path("normalized_output_government")

    for _, csv_name, _ in TABLES:
        csv_file = csv_dir / csv_name
        if not csv_file.exists():
            print(f"[ERROR] CSV 파일 없음: {csv_file}")
            return

    missing = missing_db_settings()
    if 'ORACLE_WRITE_PASSWORD' in missing:
        print("[ERROR] ORACLE_WRITE_PASSWORD 환경변수가 설정되지 않았습니다. .env.example을 복사해 .env를 만드세요.")
        return

    target = f"{ORACLE_CONFIG_WRITE['user']}@{ORACLE_CONFIG_WRITE['host']}:{ORACLE_CONFIG_WRITE['port']}/{ORACLE_CONFIG_WRITE['sid']}"
    print("=" * 70)
    print(f"[WARN] 대상 계정: {target}")
    print(f"[WARN] 다음 테이블을 DROP 후 PK/FK 없는 형태로 다시 만듭니다: {', '.join(DROP_ORDER)}")
    print("[WARN] main.py 파이프라인의 테이블 스키마와 호환되지 않습니다.")
    print("=" * 70)
    if not assume_yes:
        answer = input("계속하려면 'yes'를 입력하세요: ").strip().lower()
        if answer != 'yes':
            print("[CANCEL] 취소했습니다.")
            return

    print("[DB] 연결 중...")
    sys.stdout.flush()
    db = OracleDBManager(ORACLE_CONFIG_WRITE)
    db.connect()
    print("[OK] DB 연결 성공")
    sys.stdout.flush()

    conn = db.connection
    cursor = conn.cursor()
    loaded_counts = {}

    try:
        # 1. 테이블 DROP
        print("\n[DROP] 기존 테이블 DROP 중...")
        sys.stdout.flush()
        for table_name in DROP_ORDER:
            try:
                cursor.execute(f"DROP TABLE {table_name} CASCADE CONSTRAINTS")
                print(f"   [OK] {table_name} DROP 완료")
            except Exception:
                print(f"   [WARN] {table_name} DROP 실패 (없을 수 있음)")
            sys.stdout.flush()
        conn.commit()

        # 2. 테이블별 생성 및 적재
        for table_name, csv_name, col_type in TABLES:
            print(f"\n[TABLE] {table_name} 생성 및 적재 중...")
            df = pd.read_csv(csv_dir / csv_name, encoding='utf-8-sig')
            cols = df.columns.tolist()
            print(f"   CSV 컬럼: {cols}")
            print(f"   데이터 건수: {len(df)}건")
            sys.stdout.flush()

            # CSV 컬럼에 맞춰 동적으로 CREATE TABLE
            col_defs = [f"{col} {col_type(col)}" for col in cols]
            cursor.execute(f"CREATE TABLE {table_name} ({', '.join(col_defs)})")
            print("   [OK] 테이블 생성 완료")

            # 일괄 INSERT (NaN → NULL, numpy 숫자 → 파이썬 기본형)
            placeholders = ', '.join([f':{i+1}' for i in range(len(cols))])
            insert_sql = f"INSERT INTO {table_name} ({', '.join(cols)}) VALUES ({placeholders})"
            rows = [
                [_to_bind_value(value) for value in record]
                for record in df[cols].itertuples(index=False, name=None)
            ]
            if rows:
                cursor.executemany(insert_sql, rows)
            conn.commit()
            loaded_counts[table_name] = len(rows)
            print(f"   [OK] {len(rows)}건 INSERT 완료")
            sys.stdout.flush()

        print(f"\n[DONE] 전체 적재 완료!")
        for table_name, count in loaded_counts.items():
            print(f"   {table_name}: {count}건")
        sys.stdout.flush()

    except Exception as e:
        print(f"\n[ERROR] 오류 발생: {e}")
        sys.stdout.flush()
        import traceback
        traceback.print_exc()
        conn.rollback()
    finally:
        cursor.close()
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="(구버전) CSV로 하위 테이블을 DROP 후 재생성/적재 - BICS_DEV 전용")
    parser.add_argument('--yes', action='store_true', help="확인 입력 생략")
    args = parser.parse_args()
    load_all_csv_to_db(assume_yes=args.yes)
