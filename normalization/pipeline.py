"""여러 JSON 파일 → CSV 한 벌 (main.py / streamlit_app.py 공용 진입점)

- JSON 파일들을 읽고, (선택) DB에서 기존 TB_PLAN_DATA를 읽어 PLAN_ID 매칭을 준비한 뒤
  하나의 GovernmentStandardNormalizer로 차례로 정규화하고 CSV 6종 + 검토/점검 파일을 저장
- 파일명의 연도(20XX)가 그 파일의 문서 연도가 됨 (실적연도 = 문서연도-1, 계획연도 = 문서연도)
- 파일명 stem이 점검 리포트의 문서 이름(DOCUMENT)이 됨
- DB 연결이 실패해도 멈추지 않고 매칭 없이(TEMP_ PLAN_ID) 진행. 대응표(mapping_file)는 DB 없이도 적용
"""
import json
import logging
import re
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Optional

from .core import GovernmentStandardNormalizer

logger = logging.getLogger(__name__)


def normalize_json_files(json_files: Iterable, output_dir, db_config: Optional[Dict[str, Any]] = None,
                         progress: Optional[Callable[[str], None]] = None,
                         mapping_file=None) -> GovernmentStandardNormalizer:
    """
    여러 JSON 파일을 하나의 normalizer로 정규화하고 CSV로 저장 (main.py / streamlit_app.py 공용)

    1. JSON 로드 (실패한 파일은 로그 후 건너뜀)
    2. db_config가 있으면 DB에 연결해 기존 TB_PLAN_DATA로 PLAN_ID 매칭 (연결 실패 시 매칭 없이 진행)
    3. 파일명의 연도(20XX)를 문서 연도로 반영 후 normalize
    4. save_to_csv (+ matching_review.csv, quality_summary.csv, quality_issues.csv)

    Args:
        json_files: JSON 파일 경로 목록
        output_dir: CSV 출력 디렉토리
        db_config: 읽기용 DB 설정 (None이면 매칭 없이 TEMP_ PLAN_ID 사용)
        progress: 진행 메시지를 받는 선택적 콜백
        mapping_file: 대응표 파일 (None이면 대응표 없음, main.py/streamlit_app.py는 config 기본 경로를 넘김)

    Returns:
        정규화가 끝난 GovernmentStandardNormalizer

    Raises:
        ValueError: 로드된 JSON이 하나도 없을 때
    """
    def report(message: str) -> None:
        logger.info(message)
        if progress:
            progress(message)

    json_paths = [Path(f) for f in json_files]

    # 1. JSON 로드
    loaded = []
    for i, json_file in enumerate(json_paths, 1):
        report(f"📂 JSON 로드 중: {json_file.name} ({i}/{len(json_paths)})")
        try:
            with open(json_file, 'r', encoding='utf-8') as f:
                loaded.append((json_file, json.load(f)))
        except Exception as e:
            logger.error(f"JSON 로드 실패 {json_file.name}: {e}")

    if not loaded:
        raise ValueError("로드된 JSON이 없습니다.")

    # 2. DB 연결 (PLAN_ID 매칭용, 선택)
    db_manager = None
    if db_config:
        try:
            from oracle_db_manager import OracleDBManager  # DB 드라이버가 없어도 CSV 생성은 가능하도록 지연 import
            db_manager = OracleDBManager(db_config)
            db_manager.connect()
            report("🔗 DB 연결 (PLAN_ID 매칭용)")
        except Exception as e:
            logger.warning(f"⚠️ DB 연결 실패 - PLAN_ID 매칭 없이 진행 (TEMP_ ID 사용): {e}")
            if db_manager:
                db_manager.close()
            db_manager = None

    try:
        normalizer = GovernmentStandardNormalizer(
            str(loaded[0][0]),
            str(output_dir),
            db_manager=db_manager,
            mapping_file=mapping_file,
        )

        # 3. 각 JSON 정규화
        for json_file, json_data in loaded:
            report(f"📋 정규화 중: {json_file.name}")
            normalizer.set_document(json_file.stem)

            # 파일명에서 연도 추출
            year_match = re.search(r'(20\d{2})', json_file.stem)
            if year_match:
                doc_year = int(year_match.group(1))
                normalizer.current_context['document_year'] = doc_year
                normalizer.current_context['performance_year'] = doc_year - 1
                normalizer.current_context['plan_year'] = doc_year
                logger.info(f"   📅 연도: {doc_year}년")

            if not normalizer.normalize(json_data):
                logger.error(f"❌ 정규화 실패: {json_file.name}")

        # 4. CSV 저장
        report("💾 CSV 저장 중...")
        normalizer.save_to_csv()
    finally:
        if db_manager:
            db_manager.close()

    return normalizer
