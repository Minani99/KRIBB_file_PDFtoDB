"""
프로젝트 설정 파일
모든 경로 및 데이터베이스 설정을 중앙 관리

DB 접속 정보(특히 비밀번호)는 소스에 적지 않고 환경변수에서 읽습니다.
프로젝트 루트에 .env 파일이 있으면 python-dotenv로 자동 로드합니다.
(.env.example을 복사해 .env를 만들고 값을 채우세요. .env는 git에 올리지 않습니다.)
"""
import os
from pathlib import Path
from typing import List

# ==================== 프로젝트 경로 설정 ====================
PROJECT_ROOT = Path(__file__).parent
INPUT_DIR = PROJECT_ROOT / "input"
OUTPUT_DIR = PROJECT_ROOT / "output"
NORMALIZED_OUTPUT_GOVERNMENT_DIR = PROJECT_ROOT / "normalized_output_government"

# 필요한 디렉토리만 자동 생성
INPUT_DIR.mkdir(exist_ok=True)
OUTPUT_DIR.mkdir(exist_ok=True)
NORMALIZED_OUTPUT_GOVERNMENT_DIR.mkdir(exist_ok=True)


# ==================== .env 로드 (선택) ====================
try:
    from dotenv import load_dotenv
    load_dotenv(PROJECT_ROOT / ".env")
except ImportError:
    # python-dotenv가 없으면 OS 환경변수만 사용
    pass


# ==================== PLAN_ID 대응표 ====================
# 사람이 확인한 "PDF 사업명 ↔ PLAN_ID" 짝 (매칭에서 가장 먼저 조회). 환경변수로 다른 파일 지정 가능
PLAN_ID_MAPPING_FILE = Path(os.getenv("PLAN_ID_MAPPING_FILE") or PROJECT_ROOT / "plan_id_mapping.csv")


# ==================== Oracle 데이터베이스 설정 ====================
def _env(name: str, default: str = "") -> str:
    """환경변수 값 (비어 있으면 기본값)"""
    return os.getenv(name) or default


_ORACLE_HOST = _env("ORACLE_HOST", "192.168.73.208")
_ORACLE_PORT = int(_env("ORACLE_PORT", "1521"))
_ORACLE_SID = _env("ORACLE_SID", "bics")

# 읽기 전용: BICS 계정 - 기존 TB_PLAN_DATA 조회(PLAN_ID 매칭, BICS_DEV 복사)에만 사용 (SELECT만 수행)
ORACLE_CONFIG_READ = {
    "host": _ORACLE_HOST,
    "port": _ORACLE_PORT,
    "sid": _ORACLE_SID,
    "user": _env("ORACLE_READ_USER", "bics"),
    "password": _env("ORACLE_READ_PASSWORD"),
}

# 쓰기용: BICS_DEV 계정 - 하위 테이블(TB_PLAN_BUDGET 등) 적재
ORACLE_CONFIG_WRITE = {
    "host": _ORACLE_HOST,
    "port": _ORACLE_PORT,
    "sid": _ORACLE_SID,
    "user": _env("ORACLE_WRITE_USER", "bics_dev"),
    "password": _env("ORACLE_WRITE_PASSWORD"),
}

# 반드시 설정해야 하는 환경변수 (기본값 없음)
_REQUIRED_DB_ENV = ("ORACLE_READ_PASSWORD", "ORACLE_WRITE_PASSWORD")


def missing_db_settings() -> List[str]:
    """비어 있는 필수 DB 환경변수 이름 목록 반환 (모두 설정돼 있으면 빈 리스트)"""
    return [name for name in _REQUIRED_DB_ENV if not os.getenv(name)]
