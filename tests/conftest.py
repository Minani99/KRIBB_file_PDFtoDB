"""pytest 공용 설정 - 프로젝트 루트를 import 경로에 추가 (외부 DB 불필요)"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from normalize_government_standard import GovernmentStandardNormalizer  # noqa: E402


@pytest.fixture
def make_normalizer(tmp_path):
    """DB 없이 GovernmentStandardNormalizer 생성 (파일명 연도 = year)"""
    def _make(year: int = 2024) -> GovernmentStandardNormalizer:
        json_path = tmp_path / f"{year}년도_테스트.json"
        return GovernmentStandardNormalizer(str(json_path), str(tmp_path / "out"))
    return _make
