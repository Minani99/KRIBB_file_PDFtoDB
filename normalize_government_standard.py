"""정규화 호환 모듈 - 실제 구현은 normalization 패키지에 있음

기존 import(`from normalize_government_standard import GovernmentStandardNormalizer, normalize_json_files`)와
단독 실행 CLI를 그대로 유지하기 위한 얇은 모듈입니다. 고칠 곳은 normalization/__init__.py 의 목록을 참고하세요.
"""
import json
import logging
import sys
from pathlib import Path

try:
    from normalization import GovernmentStandardNormalizer, normalize_json_files
except ModuleNotFoundError as e:
    # 다른 폴더에서 이 파일을 경로로 직접 로드한 경우(importlib 등): 이 파일 옆의 패키지를 찾도록 경로 추가
    if e.name != 'normalization':
        raise
    sys.path.append(str(Path(__file__).resolve().parent))
    from normalization import GovernmentStandardNormalizer, normalize_json_files

__all__ = ['GovernmentStandardNormalizer', 'normalize_json_files']


if __name__ == "__main__":
    import sys

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    if len(sys.argv) < 2:
        print("사용법: python normalize_government_standard.py <JSON파일경로> [출력디렉토리]")
        print("예제: python normalize_government_standard.py output/2024년도_생명공학육성시행계획.json normalized_output_government")
        sys.exit(1)

    json_file = sys.argv[1]
    output_folder = sys.argv[2] if len(sys.argv) > 2 else "normalized_output_government"

    if not Path(json_file).exists():
        print(f" 파일을 찾을 수 없습니다: {json_file}")
        sys.exit(1)

    normalizer = GovernmentStandardNormalizer(json_file, output_folder)

    with open(json_file, 'r', encoding='utf-8') as f:
        json_data = json.load(f)

    success = normalizer.normalize(json_data)

    if success:
        normalizer.save_to_csv()
        normalizer.print_statistics()
        print(f"\n 정규화 완료! CSV 저장 위치: {output_folder}/")
    else:
        print(" 정규화 실패!")
        sys.exit(1)
