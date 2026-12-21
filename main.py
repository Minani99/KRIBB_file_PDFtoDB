#!/usr/bin/env python3
"""
생명공학육성시행계획 데이터 처리 시스템 - 메인 프로그램
PDF → JSON → 정규화 → Oracle DB 적재 파이프라인

사용법:
    python main.py                    # input 폴더의 모든 PDF 처리
    python main.py document.pdf       # 특정 PDF 파일만 처리
    python main.py --skip-db          # DB 적재 건너뛰기 (CSV만 생성)
    python main.py --workers 4        # PDF 페이지를 4개 프로세스로 병렬 추출
    python main.py --replace          # 이미 적재된 사업의 하위 데이터를 지우고 다시 적재
    python main.py --include-tentative  # 추정 매칭 사업도 적재 (기본은 보류)
    python main.py --mapping 파일.csv  # 다른 대응표 사용 (기본 plan_id_mapping.csv)
"""

import sys
from pathlib import Path
import logging
from datetime import datetime
from typing import List, Optional
import argparse

# UTF-8 출력 설정 (Windows cp949 에러 방지) - 가능한 경우에만 스트림 설정 변경
for _stream in (sys.stdout, sys.stderr):
    if _stream is not None and hasattr(_stream, 'reconfigure') and (_stream.encoding or '').lower() != 'utf-8':
        try:
            _stream.reconfigure(encoding='utf-8', errors='replace')
        except (ValueError, OSError):
            pass

# 핵심 모듈
from extract_pdf_to_json import extract_pdf_to_json
from normalize_government_standard import normalize_json_files
from config import (
    INPUT_DIR,
    OUTPUT_DIR,
    NORMALIZED_OUTPUT_GOVERNMENT_DIR,
    ORACLE_CONFIG_READ,
    ORACLE_CONFIG_WRITE,
    PLAN_ID_MAPPING_FILE,
    missing_db_settings,
)
from normalization.matching import STATUS_CONFIRMED, STATUS_TENTATIVE, STATUS_UNMATCHED
from normalization.quality import SEV_CHECK, SEV_ERROR

# DB 모듈 (선택적 - oracledb 드라이버가 없으면 CSV만 생성)
try:
    from load_oracle_direct import OracleDirectLoader
    DB_AVAILABLE = True
    DB_IMPORT_ERROR = None
except ImportError as e:
    DB_AVAILABLE = False
    DB_IMPORT_ERROR = e

logger = logging.getLogger(__name__)


class PDFtoDBPipeline:
    """PDF → DB 파이프라인"""

    def __init__(self, skip_db: bool = False, workers: int = 1, replace: bool = False,
                 include_tentative: bool = False, mapping_file=PLAN_ID_MAPPING_FILE):
        """
        Args:
            skip_db: DB 적재 건너뛰기
            workers: PDF → JSON 페이지 병렬 처리 프로세스 수
            replace: 이미 적재된 사업의 하위 데이터를 지우고 다시 적재
            include_tentative: 추정 매칭 사업도 적재 (기본: 보류)
            mapping_file: 대응표 파일 (기본: config.PLAN_ID_MAPPING_FILE)
        """
        self.workers = max(1, workers)
        self.replace = replace
        self.include_tentative = include_tentative
        self.mapping_file = mapping_file
        self.skip_db = skip_db or not self._db_ready(skip_db)

        # 디렉토리 설정
        self.input_dir = Path(INPUT_DIR)
        self.output_dir = Path(OUTPUT_DIR)
        self.normalized_dir = Path(NORMALIZED_OUTPUT_GOVERNMENT_DIR)

        # 디렉토리 생성
        self.input_dir.mkdir(exist_ok=True)
        self.output_dir.mkdir(exist_ok=True)
        self.normalized_dir.mkdir(exist_ok=True)

        # 이번 실행에서 생성된 JSON 파일
        self.json_files: List[Path] = []

        # 통계
        self.stats = {
            'start_time': datetime.now(),
            'pdf_files': [],
            'processed': 0,
            'failed': 0,
            'total_records': 0,
            'db_loaded': False,
            'db_failed': False,
            'matched': 0,
            'unmatched': 0,
            'db_records': 0,
            'db_skipped': 0,
            'db_held': 0,
            'db_failed_rows': 0,
            'match_counts': None,       # 정규화 매칭 상태 {'확정', '추정', '미매칭', 'held'}
            'quality_counts': None,     # 점검 리포트 심각도별 건수
        }

    @staticmethod
    def _db_ready(skip_db: bool) -> bool:
        """DB 적재 가능 여부 확인 (불가능하면 이유를 안내하고 False)"""
        if skip_db:
            return False
        if not DB_AVAILABLE:
            logger.warning(f"⚠️ DB 모듈 로드 실패 - CSV만 생성합니다: {DB_IMPORT_ERROR}")
            logger.warning("   'pip install -r requirements.txt'로 oracledb 설치 여부를 확인하세요.")
            return False
        missing = missing_db_settings()
        if missing:
            logger.warning(f"⚠️ DB 비밀번호 환경변수가 설정되지 않아 DB 없이(CSV만) 진행합니다: {', '.join(missing)}")
            logger.warning("   프로젝트 폴더에서 .env.example을 복사해 .env를 만들고 값을 채우세요. (예: cp .env.example .env)")
            return False
        return True

    def clean_previous_data(self):
        """이전 실행 데이터 정리"""
        logger.info("=" * 80)
        logger.info("🧹 이전 데이터 정리 중...")
        logger.info("=" * 80)

        cleaned = 0

        # JSON 파일 삭제
        for file in self.output_dir.glob("*.json"):
            try:
                file.unlink()
                cleaned += 1
            except Exception as e:
                logger.warning(f"삭제 실패 {file}: {e}")

        # CSV 파일 삭제
        for file in self.normalized_dir.glob("*.csv"):
            try:
                file.unlink()
                cleaned += 1
            except Exception as e:
                logger.warning(f"삭제 실패 {file}: {e}")

        logger.info(f"✅ {cleaned}개 파일 정리 완료\n")

    def process_pdf(self, pdf_path: Path) -> Optional[Path]:
        """단일 PDF 처리 (PDF → JSON). 성공하면 생성된 JSON 경로 반환"""
        try:
            logger.info(f"\n{'=' * 60}")
            logger.info(f"📄 처리 중: {pdf_path.name}")
            logger.info(f"{'=' * 60}")

            # 1. PDF → JSON
            logger.info("1️⃣ PDF → JSON 변환")
            json_data = extract_pdf_to_json(str(pdf_path), str(self.output_dir), workers=self.workers)

            if not json_data:
                logger.error("JSON 변환 실패")
                return None

            json_file = self.output_dir / f"{pdf_path.stem}.json"
            logger.info(f"   ✅ JSON 생성: {json_file.name}")

            return json_file

        except Exception as e:
            logger.error(f"처리 실패: {e}")
            return None

    def normalize_all(self) -> bool:
        """이번 실행에서 생성된 JSON 정규화"""
        logger.info("\n" + "=" * 60)
        logger.info("2️⃣ 데이터 정규화")
        logger.info("=" * 60)

        if not self.json_files:
            logger.error("❌ 정규화할 JSON 파일이 없습니다.")
            return False

        logger.info(f"📂 {len(self.json_files)}개 JSON 파일 정규화")

        try:
            normalizer = normalize_json_files(
                self.json_files,
                self.normalized_dir,
                db_config=None if self.skip_db else ORACLE_CONFIG_READ,
                mapping_file=self.mapping_file,
            )
        except Exception as e:
            logger.error(f"❌ 정규화 실패: {e}", exc_info=True)
            return False

        # 통계 업데이트
        for records in normalizer.data.values():
            if isinstance(records, list):
                self.stats['total_records'] += len(records)

        self.stats['match_counts'] = normalizer.match_summary()
        self.stats['quality_counts'] = normalizer.quality.severity_counts()

        normalizer.print_statistics()
        logger.info("✅ 정규화 완료")

        return True

    def load_to_database(self) -> bool:
        """Oracle DB 적재"""
        if self.skip_db:
            logger.info("\n⏭️ DB 적재 건너뜀")
            return True

        loader = None
        try:
            logger.info("\n" + "=" * 80)
            logger.info("3️⃣ Oracle 데이터베이스 적재")
            logger.info("=" * 80)

            loader = OracleDirectLoader(
                db_config_read=ORACLE_CONFIG_READ,
                db_config_write=ORACLE_CONFIG_WRITE,
                csv_dir=str(self.normalized_dir),
                replace=self.replace,
                include_tentative=self.include_tentative,
            )
            loader.connect()

            logger.info("\n📋 적재 흐름:")
            logger.info("   1️⃣ BICS.TB_PLAN_DATA 중 BICS_DEV에 없는 사업 복사 (FK용)")
            logger.info("   2️⃣ 정규화 단계에서 매칭된 PLAN_ID 확인 (TEMP_ 제외, 추정 매칭은 보류)")
            logger.info("   3️⃣ 하위 테이블 적재 → BICS_DEV")

            loader.load_with_matching()

            # 통계
            stats = loader.load_stats
            skipped = (stats['skipped_unmatched'] + stats['skipped_tentative'] + stats['skipped_existing']
                       + stats['skipped_invalid'])
            logger.info(f"\n✅ 적재 완료: {stats['total_records']:,}건")
            logger.info(f"   - PLAN_ID 있음: {stats['matched']}건")
            logger.info(f"   - 매칭 실패(TEMP_): {stats['unmatched']}건")
            logger.info(f"   - 건너뜀: {skipped}건 (추정 매칭 보류 {stats['skipped_tentative']}건) / 실패: {stats['failed']}건")

            self.stats['db_loaded'] = True
            self.stats['matched'] = stats['matched']
            self.stats['unmatched'] = stats['unmatched']
            self.stats['db_records'] = stats['total_records']
            self.stats['db_skipped'] = skipped
            self.stats['db_held'] = stats['skipped_tentative']
            self.stats['db_failed_rows'] = stats['failed']

            return True

        except Exception as e:
            logger.error(f"❌ Oracle DB 적재 실패: {e}", exc_info=True)
            self.stats['db_failed'] = True
            return False
        finally:
            if loader:
                loader.close()

    def run(self, pdf_files: List[str] = None) -> bool:
        """파이프라인 실행"""
        logger.info("\n" + "=" * 80)
        logger.info("🚀 PDF to Database 파이프라인 시작")
        logger.info("=" * 80)

        # 이전 데이터 정리
        self.clean_previous_data()

        # PDF 파일 찾기
        if pdf_files:
            pdf_list = []
            for f in pdf_files:
                if Path(f).exists():
                    pdf_list.append(Path(f))
                else:
                    logger.warning(f"⚠️ 파일을 찾을 수 없어 건너뜀: {f}")
        else:
            pdf_list = list(self.input_dir.glob("*.pdf"))

        if not pdf_list:
            logger.error(f"❌ 처리할 PDF 파일이 없습니다!")
            logger.error(f"   '{self.input_dir}' 폴더에 PDF 파일을 넣어주세요.")
            return False

        logger.info(f"📂 {len(pdf_list)}개 PDF 파일 발견\n")

        # 1단계: PDF → JSON
        for pdf_path in pdf_list:
            self.stats['pdf_files'].append(pdf_path.name)
            json_file = self.process_pdf(pdf_path)
            if json_file:
                self.stats['processed'] += 1
                self.json_files.append(json_file)
            else:
                self.stats['failed'] += 1

        if self.stats['processed'] == 0:
            logger.error("❌ 처리된 PDF가 없습니다.")
            return False

        # 2단계: JSON → CSV 정규화 (이번 실행에서 변환에 성공한 JSON만)
        if not self.normalize_all():
            logger.error("❌ 정규화 실패")
            return False

        # 3단계: DB 적재
        db_ok = self.load_to_database()

        # 최종 통계
        elapsed = (datetime.now() - self.stats['start_time']).total_seconds()

        if self.stats['db_loaded']:
            db_status = (f"✅ 적재 {self.stats['db_records']:,}건 / 건너뜀 {self.stats['db_skipped']:,}건 "
                         f"(추정 매칭 보류 {self.stats['db_held']:,}건) / 실패 {self.stats['db_failed_rows']:,}건")
        elif self.stats['db_failed']:
            db_status = "❌ 실패"
        else:
            db_status = "⏭️ 건너뜀"

        logger.info("\n" + "=" * 80)
        logger.info("📊 처리 결과")
        logger.info("=" * 80)
        logger.info(f"PDF 처리: {self.stats['processed']}/{len(pdf_list)} 성공")
        logger.info(f"총 레코드: {self.stats['total_records']:,}건")
        logger.info(f"DB 적재: {db_status}")
        for line in self._review_summary_lines():
            logger.info(line)
        logger.info(f"소요 시간: {elapsed:.1f}초")
        logger.info("=" * 80 + "\n")

        return db_ok

    def _review_summary_lines(self) -> List[str]:
        """끝 요약에 붙일 매칭 상태·점검 리포트 안내"""
        lines = []
        counts = self.stats['match_counts']
        if counts:
            lines.append(f"PLAN_ID 매칭: 확정 {counts[STATUS_CONFIRMED]}건 / 추정 {counts[STATUS_TENTATIVE]}건 / "
                         f"미매칭 {counts[STATUS_UNMATCHED]}건")
            if counts[STATUS_TENTATIVE]:
                if self.include_tentative:
                    lines.append(f"   ⚠️ 추정 {counts[STATUS_TENTATIVE]}건도 적재 대상 (--include-tentative)")
                else:
                    lines.append(f"   ⏸️ 추정 {counts[STATUS_TENTATIVE]}건은 적재 보류 → matching_review.csv 확인 "
                                 f"(맞으면 대응표에 추가: python -m normalization.mapping confirm ...)")
        severity = self.stats['quality_counts']
        if severity is not None:
            need = severity[SEV_ERROR] + severity[SEV_CHECK]
            lines.append(f"점검 필요 {need}건 (오류 {severity[SEV_ERROR]}, 확인 {severity[SEV_CHECK]}) → "
                         f"{self.normalized_dir / 'quality_issues.csv'}")
        return lines


def main():
    """메인 함수"""
    parser = argparse.ArgumentParser(
        description='생명공학육성시행계획 PDF 처리 시스템',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예제:
  python main.py                    # input 폴더의 모든 PDF 처리
  python main.py doc1.pdf doc2.pdf  # 특정 PDF 파일 처리
  python main.py --skip-db          # DB 적재 건너뛰기 (CSV만 생성)
  python main.py --workers 4        # PDF 페이지를 4개 프로세스로 병렬 추출 (큰 PDF에서 빠름)
  python main.py --replace          # 이미 적재된 사업의 하위 데이터를 지우고 다시 적재
  python main.py --include-tentative  # 추정 매칭(한쪽 이름만 맞음/유사도) 사업도 적재
  python main.py --mapping my_map.csv # 다른 대응표 파일 사용

결과 확인: normalized_output_government/ 의 matching_review.csv(매칭 상태·적재 여부),
          quality_issues.csv(점검 필요 항목), quality_summary.csv(사업별 요약)
DB 접속 정보는 환경변수(.env)로 설정합니다: .env.example을 복사해 .env를 만드세요.
        """
    )

    parser.add_argument(
        'pdf_files',
        nargs='*',
        help='처리할 PDF 파일 경로 (생략하면 input 폴더 검색)'
    )

    parser.add_argument(
        '--skip-db',
        action='store_true',
        help='데이터베이스 적재 건너뛰기 (CSV만 생성)'
    )

    parser.add_argument(
        '--workers',
        type=int,
        default=1,
        metavar='N',
        help='PDF → JSON 변환 시 페이지 병렬 처리 프로세스 수 (기본 1 = 순차)'
    )

    parser.add_argument(
        '--replace',
        action='store_true',
        help='이미 적재된 사업(PLAN_ID)의 하위 데이터를 지우고 다시 적재 (기본: 건너뜀)'
    )

    parser.add_argument(
        '--include-tentative',
        action='store_true',
        help='추정 매칭 사업도 적재 (기본: 보류하고 matching_review.csv에 표시)'
    )

    parser.add_argument(
        '--mapping',
        default=str(PLAN_ID_MAPPING_FILE),
        metavar='파일',
        help=f'PLAN_ID 대응표 CSV (기본: {PLAN_ID_MAPPING_FILE.name}, 환경변수 PLAN_ID_MAPPING_FILE)'
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s'
    )

    # 파이프라인 실행
    pipeline = PDFtoDBPipeline(skip_db=args.skip_db, workers=args.workers, replace=args.replace,
                               include_tentative=args.include_tentative, mapping_file=args.mapping)
    success = pipeline.run(args.pdf_files)

    if success:
        print("\n✅ 파이프라인 완료!")
    else:
        print("\n❌ 파이프라인 실패")

    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
